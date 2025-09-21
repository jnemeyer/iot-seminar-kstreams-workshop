#!/bin/bash

# Kafka Streams Workshop - Stop Script
# This script stops all workshop components

set -e

echo "🛑 Stopping Kafka Streams Workshop Environment"
echo "=============================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Stop Docker services
echo -e "${BLUE}Stopping Docker services...${NC}"
cd docker

if [ -f docker-compose.yml ]; then
    docker compose down
    echo -e "${GREEN}✅ Docker services stopped${NC}"
else
    echo -e "${YELLOW}⚠️  docker-compose.yml not found, skipping Docker cleanup${NC}"
fi

cd ..

# Note about Java processes
echo -e "\n${BLUE}Note about Java applications:${NC}"
echo -e "If you have running Java applications (producer/processor),"
echo -e "stop them manually with ${YELLOW}Ctrl+C${NC} in their respective terminals."

echo -e "\n${BLUE}Optional cleanup commands:${NC}"
echo -e "  🗑️  Remove all data volumes: ${YELLOW}docker compose -f docker/docker-compose.yml down -v${NC}"
echo -e "  🧹 Clean Maven builds: ${YELLOW}mvn clean${NC} (in each project directory)"
echo -e "  🐳 Remove unused Docker resources: ${YELLOW}docker system prune${NC}"

echo -e "\n${GREEN}✅ Workshop environment stopped${NC}"
echo -e "To start again, run: ${YELLOW}./start.sh${NC}"