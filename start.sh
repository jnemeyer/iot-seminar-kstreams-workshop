#!/bin/bash

# Kafka Streams Workshop - Quick Start Script
# This script starts all components for the workshop

set -e

echo "🚀 Starting Kafka Streams Workshop Environment"
echo "=============================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Check prerequisites  
echo -e "${BLUE}Checking prerequisites...${NC}"

if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker is not installed${NC}"
    exit 1
fi

if ! command -v java &> /dev/null; then
    echo -e "${RED}❌ Java is not installed${NC}"
    exit 1
fi

# Maven wrapper handles Maven dependency automatically

echo -e "${GREEN}✅ All prerequisites found${NC}"

# Start Docker infrastructure
echo -e "\n${BLUE}Starting Kafka infrastructure...${NC}"
cd docker
docker compose up -d

# Wait for Kafka to be ready
echo -e "${YELLOW}⏳ Waiting for Kafka to be ready...${NC}"
sleep 10

# Check if Kafka is responding
if docker compose exec kafka kafka-broker-api-versions --bootstrap-server kafka:29092 &> /dev/null; then
    echo -e "${GREEN}✅ Kafka is ready${NC}"
else
    echo -e "${RED}❌ Kafka failed to start properly${NC}"
    echo "Check logs with: docker compose logs kafka"
    exit 1
fi

cd ..

# Build applications
echo -e "\n${BLUE}Building applications...${NC}"

echo -e "${YELLOW}Building all applications...${NC}"
./mvnw clean compile -q -s .mvn/settings.xml
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✅ All applications built successfully${NC}"
else
    echo -e "${RED}❌ Failed to build applications${NC}"
    exit 1
fi

# Print status and next steps
echo -e "\n${GREEN}🎉 Workshop environment is ready!${NC}"
echo -e "======================================"
echo -e "${BLUE}Services running:${NC}"
echo -e "  📊 AKHQ (Kafka Web UI): http://localhost:8080"
echo -e "  🔗 Kafka Bootstrap Server: localhost:9092"
echo ""
echo -e "${BLUE}Next steps:${NC}"
echo -e "  1️⃣  Start the sensor data producer:"
echo -e "     ${YELLOW}cd sensor-data-producer && ../mvnw exec:java -s ../.mvn/settings.xml${NC}"
echo ""
echo -e "  2️⃣  In another terminal, start the streams processor:"
echo -e "     ${YELLOW}cd streams-processor && ../mvnw spring-boot:run -s ../.mvn/settings.xml${NC}"
echo ""
echo -e "  3️⃣  Open AKHQ to monitor data flow: ${YELLOW}http://localhost:8080${NC}"
echo ""
echo -e "  4️⃣  Work through the exercises in the ${YELLOW}exercises/${NC} directory"
echo ""
echo -e "${BLUE}Useful commands:${NC}"
echo -e "  📊 Check service status: ${YELLOW}docker compose -f docker/docker-compose.yml ps${NC}"
echo -e "  📋 View Kafka logs: ${YELLOW}docker compose -f docker/docker-compose.yml logs kafka${NC}"
echo -e "  🛑 Stop everything: ${YELLOW}docker compose -f docker/docker-compose.yml down${NC}"
echo ""
echo -e "${GREEN}Happy streaming! 🌊${NC}"
