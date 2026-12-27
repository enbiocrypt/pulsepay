FROM node:24-alpine AS web
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY web web
RUN npm run build

FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production NODE_OPTIONS=--max-old-space-size=160
COPY package*.json ./
RUN npm ci --omit=dev
COPY migrations migrations
COPY src src
COPY --from=web /app/web/dist web/dist
CMD ["node", "src/api.ts"]
