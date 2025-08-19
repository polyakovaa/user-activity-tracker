FROM golang:1.24-alpine 

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY internal/models/ ./internal/models/
COPY consumer/main.go ./

RUN go build -o /consumer .

CMD ["/consumer"]