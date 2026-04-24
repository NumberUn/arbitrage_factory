FROM node:20-alpine
WORKDIR /app
COPY package.json ./
# Clean install to avoid hoisting issues with @dydxprotocol/v4-proto nested modules
# SECURITY: v3.4.0 is pinned exact — do NOT use ^3.4.0 (v3.4.1 is compromised)
RUN rm -rf node_modules package-lock.json && npm install 2>&1
COPY index.js ./
EXPOSE 3100
CMD ["node", "index.js"]
