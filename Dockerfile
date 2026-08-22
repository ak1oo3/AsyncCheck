# One image definition for all five services: they share the workspace and the
# platform library, and differ only in which entrypoint they run.
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
COPY packages/shared/package.json packages/shared/
COPY services/order-service/package.json services/order-service/
COPY services/inventory-service/package.json services/inventory-service/
COPY services/payment-service/package.json services/payment-service/
COPY services/shipping-service/package.json services/shipping-service/
COPY services/notification-service/package.json services/notification-service/
RUN npm ci --omit=dev --no-audit --no-fund

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production
RUN apk add --no-cache curl tini
COPY --from=deps /app/node_modules ./node_modules
COPY package.json ./
COPY packages ./packages
COPY services ./services

ARG SERVICE=order-service
ENV SERVICE=${SERVICE}
USER node
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["sh", "-c", "exec node services/${SERVICE}/src/index.js"]
