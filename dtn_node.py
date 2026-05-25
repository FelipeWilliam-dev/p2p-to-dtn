import argparse
import json
import socket
import threading
import time
import os

class Message:
    def __init__(self, msg_id, src, dst, content, ttl, created_at):
        self.msg_id = msg_id
        self.src = src
        self.dst = dst
        self.content = content
        self.ttl = ttl
        self.created_at = created_at

    def to_dict(self):
        return {
            'msg_id': self.msg_id, 'src': self.src, 'dst': self.dst,
            'content': self.content, 'ttl': self.ttl, 'created_at': self.created_at
        }

    @staticmethod
    def from_dict(d):
        return Message(d['msg_id'], d['src'], d['dst'], d['content'], d['ttl'], d['created_at'])

class DTNNode:
    def __init__(self, node_id, p2p_port, mgmt_port, hosts_file, contacts_file):
        self.node_id = node_id
        self.p2p_port = p2p_port
        self.mgmt_port = mgmt_port
        self.hosts = self._parse_hosts(hosts_file)
        self.contacts = self._parse_contacts(contacts_file)

        self.buffer = []
        self.seen = set()
        self.next_msg_id = 1
        self.lock = threading.Lock()
        self.deliveries = []        # (msg_id, created, delivered_time)
        self.start_time = time.time()

        # Log files
        self.trans_log = open(f"transmissions_node{node_id}.log", "a")
        self.inject_log = open(f"injected_node{node_id}.log", "a")

    def _parse_hosts(self, filename):
        hosts = {}
        with open(filename) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                parts = line.split()
                if len(parts) >= 2:
                    hosts[int(parts[0])] = parts[1]
        return hosts

    def _parse_contacts(self, filename):
        contacts = []
        with open(filename) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                parts = line.split(',')
                if len(parts) != 4:
                    continue
                t_start = float(parts[0])
                t_end = float(parts[1])
                a = int(parts[2])
                b = int(parts[3])
                contacts.append((t_start, t_end, a, b))
        return contacts

    def log(self, msg):
        print(f"[{self.node_id}] {msg}", flush=True)

    def now(self):
        return time.time() - self.start_time

    # --- Gestão de contactos ---
    def schedule_contacts(self):
        for t_start, t_end, a, b in self.contacts:
            # Apenas o nó com menor ID inicia a ligação
            if self.node_id == min(a, b) and (a == self.node_id or b == self.node_id):
                other = a if b == self.node_id else b
                threading.Timer(t_start, self.initiate_contact, args=[other]).start()
                self.log(f"Agendado contacto com {other} em t={t_start}s")

    def initiate_contact(self, other_id):
        if other_id not in self.hosts:
            self.log(f"Host do nó {other_id} desconhecido.")
            return
        addr = self.hosts[other_id]
        ip, port = addr.split(':')
        port = int(port)
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5)
                s.connect((ip, port))
                # Enviar o próprio ID
                s.sendall(f"{self.node_id}\n".encode())
                self._handshake(s, other_id)
        except Exception as e:
            self.log(f"Falha ao contactar {other_id}: {e}")

    # --- Servidor P2P ---
    def start_p2p_server(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(('0.0.0.0', self.p2p_port))
        server.listen(5)
        self.log(f"Servidor P2P à escuta na porta {self.p2p_port}")
        while True:
            conn, addr = server.accept()
            try:
                # Receber ID do nó remoto
                data = conn.recv(1024).decode()
                if not data:
                    conn.close()
                    continue
                remote_id = int(data.strip())
                self.log(f"Conexão recebida de {remote_id} ({addr})")
                self._handshake(conn, remote_id)
            except Exception as e:
                self.log(f"Erro na conexão recebida: {e}")
            finally:
                conn.close()

    # --- Protocolo epidémico (troca de resumos e mensagens) ---
    def _handshake(self, sock, remote_id):
        try:
            # 1. Enviar resumo
            with self.lock:
                summary = [m.msg_id for m in self.buffer]
            sock.sendall((json.dumps(summary) + '\n').encode())
            # 2. Receber resumo
            remote_summary = json.loads(self._recv_line(sock))
            remote_set = set(remote_summary)
            # 3. Enviar mensagens que o outro não tem
            to_send = []
            with self.lock:
                for m in self.buffer:
                    if m.msg_id not in remote_set and m.ttl > 0:
                        to_send.append(m)
            for m in to_send:
                fwd = Message(m.msg_id, m.src, m.dst, m.content, m.ttl - 1, m.created_at)
                sock.sendall((json.dumps(fwd.to_dict()) + '\n').encode())
                self.log(f"Enviada {fwd} -> nó {remote_id}")
                self.trans_log.write(f"{fwd.msg_id},{self.now()}\n")
            # Fim do envio (linha vazia)
            sock.sendall(b'\n')
            # 4. Receber mensagens do outro lado
            while True:
                line = self._recv_line(sock)
                if not line:
                    break
                msg_dict = json.loads(line)
                msg = Message.from_dict(msg_dict)
                self.receive_message(msg)
        except Exception as e:
            self.log(f"Erro no handshake com {remote_id}: {e}")

    def _recv_line(self, sock):
        data = b''
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
            if b'\n' in data:
                line, data = data.split(b'\n', 1)
                return line.decode().strip()
        return data.decode().strip() if data else ''

    # --- Processamento de mensagens ---
    def receive_message(self, msg):
        with self.lock:
            if msg.msg_id in self.seen:
                return
            self.seen.add(msg.msg_id)

        if msg.ttl <= 0:
            self.log(f"Descartada {msg} (TTL expirado)")
            return

        if msg.dst == self.node_id:
            delivery_time = self.now()
            self.log(f"ENTREGUE: {msg.content} (origem {msg.src}, latência {delivery_time - msg.created_at:.2f}s)")
            with self.lock:
                self.deliveries.append((msg.msg_id, msg.created_at, delivery_time))
            # Guardar em ficheiro de entregas
            with open(f"deliveries_node{self.node_id}.log", "a") as f:
                f.write(f"{msg.msg_id},{msg.created_at},{delivery_time}\n")
            return

        with self.lock:
            self.buffer.append(msg)
            self.log(f"Armazenada {msg}")

    # --- Servidor de gestão (recebe comandos SEND) ---
    def start_mgmt_server(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(('0.0.0.0', self.mgmt_port))
        server.listen(1)
        self.log(f"Gestão à escuta na porta {self.mgmt_port}")
        while True:
            conn, addr = server.accept()
            with conn:
                data = conn.recv(1024).decode().strip()
                if data.startswith('SEND'):
                    parts = data.split(maxsplit=2)
                    if len(parts) == 3:
                        _, dst_str, content = parts
                        try:
                            dst = int(dst_str)
                            self.inject_message(dst, content)
                            conn.sendall(b'OK\n')
                        except ValueError:
                            conn.sendall(b'ERROR\n')
                    else:
                        conn.sendall(b'ERROR\n')
                else:
                    conn.sendall(b'ERROR\n')

    def inject_message(self, dst, content):
        with self.lock:
            msg_id = self.next_msg_id
            self.next_msg_id += 1
        created_at = self.now()
        msg = Message(msg_id, self.node_id, dst, content, ttl=10, created_at=created_at)
        self.log(f"Injectada: {msg}")
        self.inject_log.write(f"{msg_id},{created_at},{self.node_id},{dst}\n")
        self.receive_message(msg)

    # --- Execução principal ---
    def run(self):
        self.schedule_contacts()
        threading.Thread(target=self.start_p2p_server, daemon=True).start()
        threading.Thread(target=self.start_mgmt_server, daemon=True).start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            self.log("Encerrando...")
            self.trans_log.close()
            self.inject_log.close()

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--id', type=int, required=True)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--mgmt', type=int, required=True)
    parser.add_argument('--hosts', type=str, required=True)
    parser.add_argument('--contacts', type=str, required=True)
    args = parser.parse_args()
    node = DTNNode(args.id, args.port, args.mgmt, args.hosts, args.contacts)
    node.run()