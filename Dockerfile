# Production Dockerfile optimized for 2k+ concurrent requests
FROM node:18-alpine AS base

# Install PM2 globally for clustering
RUN npm install pm2 -g

# Set working directory
WORKDIR /app

# Create non-root user for security
RUN addgroup -g 1001 -S nodejs
RUN adduser -S nodejs -u 1001

# Copy package files
COPY package*.json ./

# Install dependencies (production only)
RUN npm ci --only=production && npm cache clean --force

# Copy source code
COPY . .

# Create upload directories
RUN mkdir -p tmp/uploads/video tmp/uploads/audio tmp/uploads/image
RUN mkdir -p logs

# Change ownership to nodejs user
RUN chown -R nodejs:nodejs /app

# Switch to non-root user
USER nodejs

# Expose the port
EXPOSE 3050

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:3050/health || exit 1

# Use PM2 for production clustering
CMD ["pm2-runtime", "start", "ecosystem.config.js"] 