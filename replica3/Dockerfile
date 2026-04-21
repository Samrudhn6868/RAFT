FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm install

# Source will be bind-mounted; copy as fallback for non-dev builds
COPY . .

EXPOSE 5001

CMD ["npm", "run", "dev"]
