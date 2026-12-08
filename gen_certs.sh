#!/bin/sh
# Development CA + server cert for the TLS override (use a real CA in production). SAN must match the broker hostname used by clients.
set -e; mkdir -p certs; cd certs
openssl req -x509 -newkey rsa:3072 -nodes -days 365 -subj "/CN=riq-ca" -keyout ca.key -out ca.crt
openssl req -newkey rsa:3072 -nodes -subj "/CN=mosquitto" -keyout server.key -out server.csr
printf "subjectAltName=DNS:mosquitto,DNS:localhost" > san.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -extfile san.ext -out server.crt
chmod 600 *.key; chmod 644 ca.crt server.crt
