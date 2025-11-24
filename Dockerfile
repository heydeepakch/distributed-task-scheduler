# --- STAGE 1: BUILD THE GO APPLICATION ---
# Use a full Go image for compilation
FROM golang:1.21-alpine AS builder

# Set the current working directory inside the container
WORKDIR /app

# Copy the go.mod and go.sum files and download dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy the source code
COPY . .

# Build the consumer executable. We use CGO_ENABLED=0 for static linking 
# so the binary can run on a minimal OS (like scratch).
RUN CGO_ENABLED=0 go build -a -installsuffix cgo -o consumer ./consumer/main.go


# --- STAGE 2: CREATE THE FINAL, TINY IMAGE ---
# Use a minimal base image (scratch is the smallest possible)
# Alpine is often used for slightly more utility if needed, but scratch is ideal for Go static binaries.
FROM scratch

# Set timezone if necessary (or rely on default if not critical)
# ENV TZ=UTC

# Copy the compiled executable and the Lua script from the builder stage
COPY --from=builder /app/consumer /consumer
# We need the Lua file for the rate limiter to load the script at runtime
COPY --from=builder /app/lua/rate_limit.lua /lua/rate_limit.lua 

# Set the entry point to run the application
ENTRYPOINT ["/consumer"]