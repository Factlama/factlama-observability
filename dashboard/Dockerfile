# OBS-12/G9 Docker MVP. `VITE_QUERY_API_BASE_URL` is deliberately left
# unset at build time: `apiConfig.tsx` then defaults to "" (relative/
# same-origin requests), which is exactly what the nginx reverse proxy
# below expects -- the dashboard's own connection-settings UI can still
# override this at runtime via localStorage if a deployment ever points
# it at a different origin.
FROM node:20-slim AS build

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY . .
RUN npm run build

FROM nginx:1.27-alpine

COPY --from=build /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf

EXPOSE 80
