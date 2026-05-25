import argparse
import json
import socket
import threading
import time
import os
import sys

class Message:
    """Representa uma mensagem no sistema DTN."""
    def __init__(self, msg_id, src, dst, content, ttl, created_at):
        self.msg_id = msg_id
        self.src = src
        self.dst = dst
        self.content = content
        self.ttl = ttl
        self.created_at = created_at

    def to_dict(self):
        return {
            'msg_id': self.msg_id,
            'src': self.src,
            'dst': self.dst,
            'content': self.content,
            'ttl': self.ttl,
            'created_at': self.created_at
        }

    @staticmethod
    def from_dict(d):
        return Message(d['msg_id'], d['src'], d['dst'], d['content'], d['ttl'], d['created_at'])

    def __repr__(self):
        return f"Message({self.msg_id}, {self.src}->{self.dst}, ttl={self.ttl})"


class LineReader:
    """Leitor de linhas com buffer para sockets TCP."""
    def __init__(self, sock):
        self.sock = sock
        self.buffer = b''

    def readline(self, timeout=None):
        """Lê uma linha completa (até \\n). Retorna string vazia se connection closed."""
        if timeout:
            self.sock.settimeout(timeout)
        try:
            while b'\n' not in self.buffer:
                data = self.sock.recv(4096)
                if not data:
                    if self.buffer:
                        line = self.buffer
                        self.buffer = b''
                        return line.decode('utf-8').strip()
                    return ''
                self.buffer += data

            line, self.buffer = self.buffer.split(b'\n', 1)
            return line.decode('utf-8').strip()
        except socket.timeout:
            raise


class LineWriter:
    """Escritor de linhas para sockets TCP."""
    def __init__(self, sock):
        self.sock = sock

    def writeline(self, text):
        """Envia texto com newline."""
        self.sock.sendall((text + '\n').encode('utf-8'))


class DTNNode:
    """Nó DTN com roteamento epidémico."""

    INITIAL_DELAY = 2.0

    def __init__(self, node_id, p2p_port, mgmt_port, hosts_file, contacts_file):
        self.node_id = node_id
        self.p2p_port = p2p_port
        self.mgmt_port = mgmt_port
        self.start_time = time.time()  

        self.hosts = self._parse_hosts(hosts_file)
        self.contacts = self._parse_contacts(contacts_file)

        self.buffer = []           
        self.seen = set()          
        self.next_msg_id = 1
        self.lock = threading.Lock()

        self.deliveries = []     


        os.makedirs("logs", exist_ok=True)
        self.trans_log = open(f"logs/transmissions_node{node_id}.log", "a")
        self.inject_log = open(f"logs/injected_node{node_id}.log", "a")
        self.delivery_log = open(f"logs/deliveries_node{node_id}.log", "a")

        # Contatos já realizados (para evitar duplicados)
        self.contacts_done = set()

        self.log(f"Nó {node_id} inicializado")
        self.log(f"Porta P2P: {p2p_port}, Porta Gestão: {mgmt_port}")

    def _parse_hosts(self, filename):
        """Parse do ficheiro hosts.txt."""
        hosts = {}
        if not os.path.exists(filename):
            self.log(f"Aviso: ficheiro {filename} não encontrado")
            return hosts

        with open(filename, 'r') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                parts = line.split()
                if len(parts) >= 2:
                    try:
                        node_id = int(parts[0])
                        hosts[node_id] = parts[1]
                    except ValueError:
                        continue
        return hosts

    def _parse_contacts(self, filename):
        """Parse do ficheiro contacts.txt."""
        contacts = []
        if not os.path.exists(filename):
            self.log(f"Aviso: ficheiro {filename} não encontrado")
            return contacts

        with open(filename, 'r') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                parts = line.split(',')
                if len(parts) != 4:
                    continue
                try:
                    t_start = float(parts[0].strip())
                    t_end = float(parts[1].strip())
                    a = int(parts[2].strip())
                    b = int(parts[3].strip())
                    contacts.append((t_start, t_end, a, b))
                except ValueError:
                    continue
        return contacts

    def log(self, msg):
        """Log com timestamp."""
        elapsed = time.time() - self.start_time
        print(f"[{elapsed:6.2f}s] Node {self.node_id}: {msg}", flush=True)

    def now(self):
        """Tempo relativo desde o arranque."""
        return time.time() - self.start_time

    # ============================================================
    # GESTÃO DE CONTACTOS
    # ============================================================

    def schedule_contacts(self):
        """Agenda os contactos baseados no contacts.txt."""
        for t_start, t_end, a, b in self.contacts:
            
            if self.node_id not in (a, b):
                continue

            other = a if b == self.node_id else b

            # Apenas o nó com menor ID inicia o contacto
            if self.node_id != min(a, b):
                continue

            # Calcular delay total (t_start + INITIAL_DELAY)
            delay = max(0.0, t_start + self.INITIAL_DELAY - self.now())

            self.log(f"Agendado contacto com nó {other} em {t_start + self.INITIAL_DELAY:.1f}s (atraso inicial {self.INITIAL_DELAY}s)")

            timer = threading.Timer(delay, self.initiate_contact, args=(other, t_start, t_end))
            timer.daemon = True
            timer.start()

    def initiate_contact(self, other_id, t_start, t_end):
        """Inicia um contacto com outro nó (apenas uma vez)."""
        contact_key = tuple(sorted([self.node_id, other_id]))
        if contact_key in self.contacts_done:
            self.log(f"Contacto com {other_id} já realizado, ignorando")
            return

        self.contacts_done.add(contact_key)
        self.log(f"Iniciando contacto com nó {other_id}")

        if other_id not in self.hosts:
            self.log(f"Host do nó {other_id} desconhecido")
            return

        addr = self.hosts[other_id]
        try:
            ip, port = addr.split(':')
            port = int(port)
        except (ValueError, AttributeError):
            self.log(f"Formato de endereço inválido: {addr}")
            return

        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(10)
                sock.connect((ip, port))

                reader = LineReader(sock)
                writer = LineWriter(sock)

                # === LADO CLIENTE (quem inicia) ===
                # Passo 1: Enviar o próprio ID
                writer.writeline(str(self.node_id))

                # Passo 2: Enviar o nosso resumo (lista de msg_ids)
                with self.lock:
                    my_summary = [m.msg_id for m in self.buffer]
                writer.writeline(json.dumps(my_summary))

                # Passo 3: Receber ID do servidor
                remote_id_str = reader.readline()
                if not remote_id_str:
                    raise ConnectionError("Não recebeu ID do servidor")
                remote_id = int(remote_id_str)

                # Passo 4: Receber resumo do servidor
                remote_summary_line = reader.readline()
                if not remote_summary_line:
                    raise ConnectionError("Não recebeu resumo do servidor")
                remote_summary = json.loads(remote_summary_line)

                # Passo 5: Enviar mensagens que o outro não tem
                self._send_missing_messages(sock, set(remote_summary), remote_id)

                # Passo 6: Receber mensagens do servidor
                self._receive_messages(sock, remote_id)

                self.log(f"Contacto com nó {other_id} concluído")

        except socket.timeout:
            self.log(f"Timeout ao contactar nó {other_id}")
        except ConnectionError as e:
            self.log(f"Erro de conexão com nó {other_id}: {e}")
        except Exception as e:
            self.log(f"Erro ao contactar nó {other_id}: {type(e).__name__}: {e}")

    # ============================================================
    # SERVIDOR P2P
    # ============================================================

    def start_p2p_server(self):
        """Servidor que aceita conexões P2P."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.settimeout(1.0)

        try:
            server.bind(('0.0.0.0', self.p2p_port))
            server.listen(5)
            self.log(f"Servidor P2P à escuta na porta {self.p2p_port}")

            while True:
                try:
                    conn, addr = server.accept()
                    # Processar cada conexão numa thread separada
                    thread = threading.Thread(
                        target=self._handle_p2p_connection,
                        args=(conn, addr),
                        daemon=True
                    )
                    thread.start()
                except socket.timeout:
                    continue
                except Exception as e:
                    self.log(f"Erro no accept: {e}")
                    break
        finally:
            server.close()

    def _handle_p2p_connection(self, conn, addr):
        """Trata uma conexão P2P recebida."""
        try:
            conn.settimeout(10)
            reader = LineReader(conn)
            writer = LineWriter(conn)

            # === LADO SERVIDOR (quem aceita) ===
            # Passo 1: Receber ID do cliente
            client_id_str = reader.readline()
            if not client_id_str:
                conn.close()
                return
            client_id = int(client_id_str)
            self.log(f"Conexão recebida de nó {client_id} ({addr})")

            # Passo 2: Receber resumo do cliente
            client_summary_line = reader.readline()
            if not client_summary_line:
                raise ConnectionError("Não recebeu resumo do cliente")
            client_summary = json.loads(client_summary_line)

            # Passo 3: Enviar o nosso ID
            writer.writeline(str(self.node_id))

            # Passo 4: Enviar o nosso resumo
            with self.lock:
                my_summary = [m.msg_id for m in self.buffer]
            writer.writeline(json.dumps(my_summary))

            # Passo 5: Enviar mensagens que o cliente não tem
            self._send_missing_messages(conn, set(client_summary), client_id)

            # Passo 6: Receber mensagens do cliente
            self._receive_messages(conn, client_id)

            self.log(f"Processado contacto com nó {client_id}")

        except socket.timeout:
            self.log(f"Timeout na conexão de {addr}")
        except ConnectionError as e:
            self.log(f"Erro na conexão de {addr}: {e}")
        except Exception as e:
            self.log(f"Erro ao processar conexão de {addr}: {type(e).__name__}: {e}")
        finally:
            try:
                conn.close()
            except:
                pass

    # ============================================================
    # TROCA DE MENSAGENS
    # ============================================================

    def _send_missing_messages(self, sock, remote_summary_set, remote_id):
        """Envia mensagens que o nó remoto não tem."""
        with self.lock:
            to_send = [
                m for m in self.buffer
                if m.msg_id not in remote_summary_set and m.ttl > 0
            ]

        for msg in to_send:
            # Criar mensagem com TTL decrementado
            fwd = Message(
                msg.msg_id, msg.src, msg.dst,
                msg.content, msg.ttl - 1, msg.created_at
            )
            writer = LineWriter(sock)
            writer.writeline(json.dumps(fwd.to_dict()))

            self.log(f"Enviada {fwd} para nó {remote_id}")
            self.trans_log.write(f"{fwd.msg_id},{self.now()}\n")
            self.trans_log.flush()

        # Enviar linha vazia para indicar fim
        writer = LineWriter(sock)
        writer.writeline("")

    def _receive_messages(self, sock, remote_id):
        """Recebe mensagens do nó remoto até linha vazia."""
        reader = LineReader(sock)

        while True:
            line = reader.readline()
            if line == "":  # Linha vazia = fim
                break

            try:
                msg_dict = json.loads(line)
                msg = Message.from_dict(msg_dict)
                self.receive_message(msg, from_node=remote_id)
            except (json.JSONDecodeError, KeyError) as e:
                self.log(f"Erro ao processar mensagem de {remote_id}: {e}")

    # ============================================================
    # PROCESSAMENTO DE MENSAGENS
    # ============================================================

    def receive_message(self, msg, from_node=None):
        """Processa uma mensagem recebida (da rede ou injetada localamente)."""
        with self.lock:
            if msg.msg_id in self.seen:
                return
            self.seen.add(msg.msg_id)

        if msg.ttl <= 0:
            self.log(f"Descartada {msg} (TTL expirado)")
            return

        if msg.dst == self.node_id:
            delivery_time = self.now()
            latency = delivery_time - msg.created_at

            self.log(f"✓ ENTREGUE: {msg.content} (origem {msg.src}, latência {latency:.2f}s)")

            with self.lock:
                self.deliveries.append((msg.msg_id, msg.created_at, delivery_time))

            self.delivery_log.write(f"{msg.msg_id},{msg.created_at},{delivery_time}\n")
            self.delivery_log.flush()
            return

        with self.lock:
            self.buffer.append(msg)
            self.log(f"Armazenada {msg} (buffer size: {len(self.buffer)})")

    # ============================================================
    # SERVIDOR DE GESTÃO
    # ============================================================

    def start_mgmt_server(self):
        """Servidor de gestão para injetar mensagens."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.settimeout(1.0)

        try:
            server.bind(('0.0.0.0', self.mgmt_port))
            server.listen(1)
            self.log(f"Servidor de gestão à escuta na porta {self.mgmt_port}")

            while True:
                try:
                    conn, addr = server.accept()
                    self._handle_mgmt_connection(conn, addr)
                except socket.timeout:
                    continue
                except Exception as e:
                    self.log(f"Erro no mgmt accept: {e}")
                    break
        finally:
            server.close()

    def _handle_mgmt_connection(self, conn, addr):
        """Treat a management connection."""
        try:
            conn.settimeout(5)
            data = conn.recv(1024).decode('utf-8').strip()

            if data.startswith('SEND'):
                parts = data.split(maxsplit=2)
                if len(parts) == 3:
                    dst_str, content = parts[1], parts[2]
                    try:
                        dst = int(dst_str)
                        self.inject_message(dst, content)
                        conn.sendall(b'OK\n')
                    except ValueError:
                        conn.sendall(b'ERROR: invalid destination\n')
                else:
                    conn.sendall(b'ERROR: invalid SEND format\n')
            else:
                conn.sendall(b'ERROR: unknown command\n')
        except Exception as e:
            self.log(f"Erro na conexão de gestão: {e}")
        finally:
            conn.close()

    def inject_message(self, dst, content):
        """Injeta uma nova mensagem no nó."""
        with self.lock:
            msg_id = self.next_msg_id
            self.next_msg_id += 1

        created_at = self.now()
        msg = Message(msg_id, self.node_id, dst, content, ttl=10, created_at=created_at)

        self.log(f"INJETADA: {msg} -> destino {dst}")

        self.inject_log.write(f"{msg_id},{created_at},{self.node_id},{dst}\n")
        self.inject_log.flush()

        self.receive_message(msg, from_node=self.node_id)

    # ============================================================
    # EXECUÇÃO PRINCIPAL
    # ============================================================

    def run(self):
        """Inicia todos os serviços do nó."""
        p2p_thread = threading.Thread(target=self.start_p2p_server, daemon=True)
        p2p_thread.start()

        mgmt_thread = threading.Thread(target=self.start_mgmt_server, daemon=True)
        mgmt_thread.start()

        time.sleep(0.5)

        self.schedule_contacts()

        self.log("Nó em execução. Prima Ctrl+C para terminar.")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            self.log("Encerrando...")
        finally:
            self.shutdown()

    def shutdown(self):
        """Encerra o nó e fecha os ficheiros."""
        self.trans_log.close()
        self.inject_log.close()
        self.delivery_log.close()
        self.log("Nó encerrado.")


def main():
    parser = argparse.ArgumentParser(description='DTN Node com Epidemic Routing')
    parser.add_argument('--id', type=int, required=True, help='ID do nó')
    parser.add_argument('--port', type=int, required=True, help='Porta P2P')
    parser.add_argument('--mgmt', type=int, required=True, help='Porta de gestão')
    parser.add_argument('--hosts', type=str, required=True, help='Ficheiro hosts.txt')
    parser.add_argument('--contacts', type=str, required=True, help='Ficheiro contacts.txt')

    args = parser.parse_args()

    node = DTNNode(
        node_id=args.id,
        p2p_port=args.port,
        mgmt_port=args.mgmt,
        hosts_file=args.hosts,
        contacts_file=args.contacts
    )
    node.run()


if __name__ == '__main__':
    main()