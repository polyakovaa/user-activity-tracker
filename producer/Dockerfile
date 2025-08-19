FROM golang:1.24-alpine

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY internal/models/ ./internal/models/
COPY producer/main.go ./

RUN go build -o /producer .

CMD ["/producer"]