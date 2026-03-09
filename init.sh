#!/bin/bash
set -e
BASE_DIR=~/git/telco
GREEN='\033[0;32m'
BLUE='\033[0;34m'
NC='\033[0m'
echo -e "${BLUE}Initializing telco repos...${NC}\n"

cd "$BASE_DIR/telco-call-orchestrator"
echo -e "${BLUE}[1/10]${NC} call-orchestrator"
echo "module telco-call-orchestrator" > go.mod
echo "go 1.21" >> go.mod
echo 'package main; import "log"; func main() { log.Println("OK") }' > main.go
mkdir -p internal/{orchestrator,models,kafka,grpc}
echo "# Telco Call Orchestrator" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-asr-service"
echo -e "${BLUE}[2/10]${NC} asr-service"
echo "fastapi==0.104.1" > requirements.txt
echo "from fastapi import FastAPI; app = FastAPI()" > main.py
mkdir -p app/{api,services,models}
echo "# ASR Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-intelligence-service"
echo -e "${BLUE}[3/10]${NC} intelligence-service"
echo "fastapi==0.104.1" > requirements.txt
echo "from fastapi import FastAPI; app = FastAPI()" > main.py
mkdir -p app/{api,models,services}
echo "# Intelligence Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-routing-service"
echo -e "${BLUE}[4/10]${NC} routing-service"
echo "module telco-routing-service" > go.mod
echo "go 1.21" >> go.mod
echo 'package main; import "log"; func main() { log.Println("OK") }' > main.go
mkdir -p internal/{routing,agents}
echo "# Routing Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-recording-service"
echo -e "${BLUE}[5/10]${NC} recording-service"
echo "module telco-recording-service" > go.mod
echo "go 1.21" >> go.mod
echo 'package main; import "log"; func main() { log.Println("OK") }' > main.go
mkdir -p internal/{recorder,storage}
echo "# Recording Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-cti-service"
echo -e "${BLUE}[6/10]${NC} cti-service"
echo "module telco-cti-service" > go.mod
echo "go 1.21" >> go.mod
echo 'package main; import "log"; func main() { log.Println("OK") }' > main.go
mkdir -p internal/{cti,crm}
echo "# CTI Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-analytics-service"
echo -e "${BLUE}[7/10]${NC} analytics-service"
echo "fastapi==0.104.1" > requirements.txt
echo "from fastapi import FastAPI; app = FastAPI()" > main.py
mkdir -p app/{api,services} queries
echo "# Analytics Service" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-infrastructure"
echo -e "${BLUE}[8/10]${NC} infrastructure"
mkdir -p terraform/{modules,environments} kubernetes
echo "# Infrastructure" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-api-gateway"
echo -e "${BLUE}[9/10]${NC} api-gateway"
mkdir -p plugins config
echo "# API Gateway" > README.md
git add . 2>/dev/null || true && git commit -m "init" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

cd "$BASE_DIR/telco-sip-gateway"
echo -e "${BLUE}[10/10]${NC} sip-gateway"
git add . 2>/dev/null || true && git commit -m "complete" 2>/dev/null || true
echo -e "${GREEN}✅${NC}"

echo -e "\n${BLUE}Pushing all...${NC}"
for repo in "$BASE_DIR"/telco-*; do
    cd "$repo"
    git push -u origin main 2>/dev/null && echo -e "${GREEN}✅ $(basename $repo)${NC}" || true
done

echo -e "\n${GREEN}🎉 DONE!${NC}"
