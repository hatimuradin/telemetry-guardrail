FROM nginx:latest

# Copy config
COPY nginx.conf /etc/nginx/nginx.conf

# Fix permissions
RUN chmod 644 /etc/nginx/nginx.conf && chown root:root /etc/nginx/nginx.conf

# Expose port
EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
