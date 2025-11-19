## General Setup
This project is developed with microservices architecture and
* For general setup u can use make upbuild (up and build are seperated for having more control)
* Database seeds are done with initdb.sql and for creating samples (healthy and spike) make seed can be used

## API Usage
In addition to curl examples described in description section a minimal Postman collection is provided in root.

## Environment Variables
Environment variables are geting loaded using config tool in root of project. (Kafka topics, Database DSN, Services Addresses)

## Testing
1. Use make seed to generate samples.
2. Use API to ingest healthy events (CURL or Postman)
3. Use API to ingest anomaly events
4. Use API to retrieve alerts