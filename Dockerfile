FROM python:3.9-slim
WORKDIR /app
RUN mkdir -p logs
COPY . .