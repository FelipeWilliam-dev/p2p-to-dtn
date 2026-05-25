"""
Script de teste local (sem Docker) para verificar o protocolo.
Executa 2 nós localmente e verifica a entrega de mensagens.
"""

import subprocess
import time
import socket
import sys
import os
import signal

NODE1_P2P = 5101
NODE1_MGMT = 6101
NODE2_P2P = 5102
NODE2_MGMT = 6102

HOSTS_FILE = "/tmp/test_hosts.txt"
CONTACTS_FILE = "/tmp/test_contacts.txt"

def setup_files():
    """Cria ficheiros de configuração."""
    with open(HOSTS_FILE, 'w') as f:
        f.write("1 localhost:5101\n")
        f.write("2 localhost:5102\n")

    with open(CONTACTS_FILE, 'w') as f:
        f.write("2.0, 5.0, 1, 2\n")

def run_node(node_id, p2p_port, mgmt_port):
    """Executa um nó como processo."""
    env = os.environ.copy()
    env['PYTHONUNBUFFERED'] = '1'

    proc = subprocess.Popen(
        [sys.executable, "dtn_node.py",
         "--id", str(node_id),
         "--port", str(p2p_port),
         "--mgmt", str(mgmt_port),
         "--hosts", HOSTS_FILE,
         "--contacts", CONTACTS_FILE],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1
    )
    return proc

def send_message(host, port, dst, content):
    """Envia uma mensagem via socket de gestão."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(5)
            s.connect((host, port))
            s.sendall(f"SEND {dst} {content}".encode())
            resp = s.recv(1024).decode()
            return "OK" in resp
    except Exception as e:
        print(f"Erro ao enviar mensagem: {e}")
        return False

def stream_output(proc, name):
    """Stream output from process."""
    for line in proc.stdout:
        print(f"[{name}] {line}", end='')

def main():
    print("=== Teste Local de Protocolo DTN ===\n")

    setup_files()
    print("Ficheiros de configuração criados.\n")

    # Iniciar nós
    print("A iniciar nó 1...")
    node1 = run_node(1, NODE1_P2P, NODE1_MGMT)
    time.sleep(1)

    print("A iniciar nó 2...")
    node2 = run_node(2, NODE2_P2P, NODE2_MGMT)
    time.sleep(1)

    # Streams de output
    import threading
    t1 = threading.Thread(target=stream_output, args=(node1, "NODE1"), daemon=True)
    t2 = threading.Thread(target=stream_output, args=(node2, "NODE2"), daemon=True)
    t1.start()
    t2.start()

    # Esperar pelo contato (2 segundos + 2 segundos INITIAL_DELAY = 4s)
    print("\nA injectar mensagem do nó 1 para nó 4 (que não existe)...\n")
    send_message("localhost", NODE1_MGMT, 2, "Hello from node1!")

    # Esperar contactos
    print("\nAguardar 8 segundos para contactos...\n")
    time.sleep(8)

    # Verificar logs
    print("\n=== Resultados ===\n")

    # Deliveries do nó 2
    if os.path.exists("logs/deliveries_node2.log"):
        print("Entregas no nó 2:")
        with open("logs/deliveries_node2.log") as f:
            print(f.read())

    # Transmissões
    for i in [1, 2]:
        if os.path.exists(f"logs/transmissions_node{i}.log"):
            print(f"Transmissões nó {i}:")
            with open(f"logs/transmissions_node{i}.log") as f:
                print(f.read())

    # Encerrar
    print("\nA encerrar nós...")
    node1.terminate()
    node2.terminate()
    node1.wait()
    node2.wait()

    print("\nTeste concluído.")

if __name__ == '__main__':
    main()