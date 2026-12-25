#!/bin/bash
set -e
git pull origin main
CGO_ENABLED=0 go build -o scanner .
./scanner
