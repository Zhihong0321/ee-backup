# Debian trixie ships the Postgres 17 client: pg_dump must be at least as new as
# production (16) and pg_restore must match the playground (17).
FROM node:22-trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-client ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY . .
CMD ["node", "server.js"]
