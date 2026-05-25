import socket
import sys

if len(sys.argv) != 5:
    print("Uso: python inject.py <host> <porta_mgmt> <destino> <mensagem>")
    sys.exit(1)

host, port, dst, msg = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.connect((host, port))
    s.sendall(f"SEND {dst} {msg}".encode())
    resp = s.recv(1024).decode()
    print(resp)