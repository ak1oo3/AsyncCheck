import { EVENTS } from '@asynccheck/shared';

/**
 * The saga definition. Forward commands run in `seq` order; compensations run
 * in strict reverse `seq` order over the steps that actually completed.
 */
export const STEPS = Object.freeze([
  { name: 'RESERVE_INVENTORY', seq: 1, command: EVENTS.INVENTORY_RESERVE, compensation: EVENTS.INVENTORY_RELEASE },
  { name: 'CHARGE_PAYMENT', seq: 2, command: EVENTS.PAYMENT_CHARGE, compensation: EVENTS.PAYMENT_REFUND },
  { name: 'CREATE_SHIPMENT', seq: 3, command: EVENTS.SHIPPING_SCHEDULE, compensation: EVENTS.SHIPPING_CANCEL },
]);

export const STATUS = Object.freeze({
  PENDING: 'PENDING',
  AWAITING_INVENTORY: 'AWAITING_INVENTORY',
  AWAITING_PAYMENT: 'AWAITING_PAYMENT',
  AWAITING_SHIPMENT: 'AWAITING_SHIPMENT',
  CONFIRMED: 'CONFIRMED',
  COMPENSATING: 'COMPENSATING',
  FAILED: 'FAILED',
});

const TERMINAL = new Set([STATUS.CONFIRMED, STATUS.FAILED]);
const byName = (name) => STEPS.find((s) => s.name === name);

const stepOf = (snapshot, name) => snapshot.steps.find((s) => s.step === name);

/** Highest-seq step that completed and has not been compensated yet. */
function nextCompensation(snapshot, overrides = {}) {
  const statusOf = (name) => overrides[name] ?? stepOf(snapshot, name)?.status;
  return [...STEPS]
    .sort((a, b) => b.seq - a.seq)
    .find((s) => statusOf(s.name) === 'COMPLETED');
}

function compensationCommand(step, snapshot, overrides) {
  const { order } = snapshot;
  if (step.compensation === EVENTS.INVENTORY_RELEASE) {
    return {
      type: EVENTS.INVENTORY_RELEASE,
      payload: { orderId: order.id, items: order.items },
    };
  }
  if (step.compensation === EVENTS.PAYMENT_REFUND) {
    const detail = overrides?.detail?.CHARGE_PAYMENT ?? stepOf(snapshot, 'CHARGE_PAYMENT')?.detail ?? {};
    return {
      type: EVENTS.PAYMENT_REFUND,
      payload: {
        orderId: order.id,
        amountCents: order.totalCents,
        currency: order.currency,
        providerRef: detail.providerRef ?? null,
      },
    };
  }
  return { type: EVENTS.SHIPPING_CANCEL, payload: { orderId: order.id } };
}

/**
 * Begin (or continue) rollback: issue the next compensating command, or, when
 * nothing is left to undo, drive the order to FAILED.
 */
function rollback(snapshot, { steps = [], failureReason, overrides = {} }) {
  const next = nextCompensation(snapshot, overrides);
  if (!next) {
    return {
      status: STATUS.FAILED,
      failureReason,
      steps,
      emit: [
        {
          type: EVENTS.ORDER_FAILED,
          payload: {
            orderId: snapshot.order.id,
            customerId: snapshot.order.customerId,
            reason: failureReason,
            compensated: snapshot.steps
              .filter((s) => s.status === 'COMPENSATED' || overrides[s.step] === 'COMPENSATED')
              .map((s) => s.step),
          },
        },
      ],
      terminal: 'failed',
    };
  }
  return {
    status: STATUS.COMPENSATING,
    failureReason,
    steps: [...steps, { step: next.name, status: 'COMPENSATING' }],
    emit: [compensationCommand(next, snapshot, overrides)],
    compensating: next.name,
  };
}

/**
 * Pure transition function: (saga snapshot, inbound event) -> decision.
 *
 * Returns null for anything that does not move the saga -- a late reply for a
 * step already settled, or any reply arriving after a terminal state. That is a
 * second line of defence behind the event-id ledger: even a *distinct* event
 * that repeats a transition cannot double-apply it.
 */
export function decide(snapshot, event) {
  const { order } = snapshot;
  if (TERMINAL.has(snapshot.status)) return null;

  const settled = (name, status) => stepOf(snapshot, name)?.status === status;

  switch (event.type) {
    case EVENTS.INVENTORY_RESERVED: {
      if (settled('RESERVE_INVENTORY', 'COMPLETED')) return null;
      return {
        status: STATUS.AWAITING_PAYMENT,
        steps: [{ step: 'RESERVE_INVENTORY', status: 'COMPLETED', detail: { reservationId: event.payload.reservationId ?? null } }],
        emit: [
          {
            type: EVENTS.PAYMENT_CHARGE,
            payload: {
              orderId: order.id,
              customerId: order.customerId,
              amountCents: order.totalCents,
              currency: order.currency,
              simulate: order.simulate,
            },
          },
        ],
      };
    }

    case EVENTS.INVENTORY_REJECTED: {
      if (settled('RESERVE_INVENTORY', 'FAILED')) return null;
      // Nothing succeeded yet, so rollback finds no completed step and the
      // order fails immediately -- no compensating traffic at all.
      return rollback(snapshot, {
        steps: [{ step: 'RESERVE_INVENTORY', status: 'FAILED', detail: { reason: event.payload.reason } }],
        failureReason: event.payload.reason ?? 'inventory_rejected',
        overrides: { RESERVE_INVENTORY: 'FAILED' },
      });
    }

    case EVENTS.PAYMENT_COMPLETED: {
      if (settled('CHARGE_PAYMENT', 'COMPLETED')) return null;
      return {
        status: STATUS.AWAITING_SHIPMENT,
        steps: [{ step: 'CHARGE_PAYMENT', status: 'COMPLETED', detail: { providerRef: event.payload.providerRef } }],
        emit: [
          {
            type: EVENTS.SHIPPING_SCHEDULE,
            payload: {
              orderId: order.id,
              customerId: order.customerId,
              items: order.items,
              simulate: order.simulate,
            },
          },
        ],
      };
    }

    case EVENTS.PAYMENT_FAILED: {
      if (settled('CHARGE_PAYMENT', 'FAILED')) return null;
      return rollback(snapshot, {
        steps: [{ step: 'CHARGE_PAYMENT', status: 'FAILED', detail: { reason: event.payload.reason } }],
        failureReason: event.payload.reason ?? 'payment_failed',
        overrides: { CHARGE_PAYMENT: 'FAILED' },
      });
    }

    case EVENTS.SHIPPING_SCHEDULED: {
      if (settled('CREATE_SHIPMENT', 'COMPLETED')) return null;
      return {
        status: STATUS.CONFIRMED,
        steps: [{ step: 'CREATE_SHIPMENT', status: 'COMPLETED', detail: { trackingNo: event.payload.trackingNo } }],
        emit: [
          {
            type: EVENTS.ORDER_CONFIRMED,
            payload: {
              orderId: order.id,
              customerId: order.customerId,
              totalCents: order.totalCents,
              currency: order.currency,
              trackingNo: event.payload.trackingNo,
              carrier: event.payload.carrier,
            },
          },
        ],
        terminal: 'confirmed',
      };
    }

    case EVENTS.SHIPPING_FAILED: {
      if (settled('CREATE_SHIPMENT', 'FAILED')) return null;
      // Payment already succeeded here, so rollback issues the refund first and
      // only then releases the stock -- reverse order, one hop at a time.
      return rollback(snapshot, {
        steps: [{ step: 'CREATE_SHIPMENT', status: 'FAILED', detail: { reason: event.payload.reason } }],
        failureReason: event.payload.reason ?? 'shipping_failed',
        overrides: { CREATE_SHIPMENT: 'FAILED' },
      });
    }

    case EVENTS.PAYMENT_REFUNDED:
    case EVENTS.INVENTORY_RELEASED:
    case EVENTS.SHIPPING_CANCELLED: {
      const name =
        event.type === EVENTS.PAYMENT_REFUNDED
          ? 'CHARGE_PAYMENT'
          : event.type === EVENTS.INVENTORY_RELEASED
            ? 'RESERVE_INVENTORY'
            : 'CREATE_SHIPMENT';
      if (settled(name, 'COMPENSATED')) return null;
      return rollback(snapshot, {
        steps: [{ step: name, status: 'COMPENSATED' }],
        failureReason: snapshot.order.failureReason ?? 'compensated',
        overrides: { [name]: 'COMPENSATED' },
      });
    }

    default:
      return null;
  }
}

export const SAGA_REPLY_KEYS = Object.freeze([
  EVENTS.INVENTORY_RESERVED,
  EVENTS.INVENTORY_REJECTED,
  EVENTS.INVENTORY_RELEASED,
  EVENTS.PAYMENT_COMPLETED,
  EVENTS.PAYMENT_FAILED,
  EVENTS.PAYMENT_REFUNDED,
  EVENTS.SHIPPING_SCHEDULED,
  EVENTS.SHIPPING_FAILED,
  EVENTS.SHIPPING_CANCELLED,
]);

export { byName };
