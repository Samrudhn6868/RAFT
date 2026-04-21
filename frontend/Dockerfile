FROM node:20-alpine

WORKDIR /app

RUN npm install -g serve

# Source will be bind-mounted
COPY . .

EXPOSE 3000

CMD ["serve", "-p", "3000", "."]
