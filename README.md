
# DTN Epidemic Routing - Sistema Distribuído

Sistema de roteamento epidémico (Epidemic Routing) para redes DTN (Delay-Tolerant Networking) implementado em Python com Docker.

## 📁 Estrutura de Ficheiros

```text
.
├── dtn_node.py          # Script principal do nó DTN
├── inject.py            # Script para injetar mensagens
├── compute_metrics.py   # Script para calcular métricas
├── hosts.txt            # Mapeamento ID -> host:port
├── contacts.txt         # Contactos entre nós (alterado conforme a branch)
├── Dockerfile           # Imagem Docker
├── docker-compose.yml   # Orquestração dos 4 nós
└── logs/                # Diretório para logs
    ├── injected_node*.log
    ├── deliveries_node*.log
    └── transmissions_node*.log

```

## 🔀 Gestão de Cenários via Git

Os cenários de simulação estão isolados em *branches* específicas. O arquivo `contacts.txt` muda automaticamente dependendo da *branch* ativa.

* **`main`**: Contém o cenário **Cadeia** (A↔B↔C↔D).
* **`dense`**: Contém o cenário **Denso** (Alta conectividade).
* **`sparse`**: Contém o cenário **Esparso** (Baixa conectividade).

Para testar um cenário específico, mude de *branch* antes de subir os contêineres:

```bash
# Exemplo para mudar para o cenário denso:
git checkout dense

```

## 🚀 Passos para Executar

### 1. Limpar logs e contêineres anteriores

É fundamental limpar os resíduos de simulações passadas para garantir a precisão das métricas.

```bash
docker compose down
rm -rf logs/*.log
mkdir -p logs

```

### 2. Escolher o cenário e iniciar a rede

Certifique-se de estar na *branch* desejada e inicie a orquestração (adicionamos a flag `--build` para garantir que as alterações no `contacts.txt` sejam refletidas):

```bash
git checkout main  # ou 'dense', ou 'sparse'
docker compose up --build -d

```

### 3. Acompanhar a simulação (Opcional)

Para visualizar o roteamento epidêmico acontecendo em tempo real:

```bash
docker compose logs -f

```

### 4. Injetar mensagens

Aguarde cerca de **2 segundos** após iniciar os nós para que os servidores internos iniciem e, em seguida, injete as mensagens rapidamente:

```bash
# Mensagem do nó 1 para nó 4
python3 inject.py 127.0.0.1 6001 4 "Mensagem teste 1"

# Mensagem do nó 2 para nó 3
python3 inject.py 127.0.0.1 6002 3 "Mensagem teste 2"

# Mensagem do nó 1 para nó 2
python3 inject.py 127.0.0.1 6001 2 "Mensagem teste 3"

```

### 5. Aguardar e Parar a Simulação

Aguarde até que as janelas de contato terminem (de 8 a 15 segundos, dependendo do cenário). Depois, pare a rede:

```bash
docker compose down

```

### 6. Calcular métricas

```bash
python3 compute_metrics.py

```

---

## 📊 Detalhamento dos Cenários

### Branch `main` (Cenário Cadeia)

Apenas contactos adjacentes. A mensagem precisa propagar por toda a rede em saltos sequenciais.

* **Contatos:** 1↔2 (2-4s), 2↔3 (4-6s), 3↔4 (6-8s)
* **Esperado:** Mensagem atinge o destino final, porém com latência maior.

### Branch `dense` (Cenário Denso)

Contactos frequentes entre múltiplos nós (rede bem conectada).

* **Contatos:** Múltiplas conexões simultâneas a partir de 2.0s.
* **Esperado:** Taxa de entrega ~100%, latência mínima, overhead de transmissões moderado a alto devido à replicação.

### Branch `sparse` (Cenário Esparso)

Poucos contactos, com janelas curtas entre nós não diretamente conectados.

* **Contatos:** 1↔2 (2-3s), 2↔3 (4-5s), 3↔4 (6-7s)
* **Esperado:** Taxa de entrega mais sensível a atrasos. Maior latência.

---

## 📋 Protocolo de Comunicação e Handshake

Quando dois nós se encontram, a comunicação segue estritamente este fluxo P2P:

1. **Cliente** conecta ao **Servidor** (O nó com menor ID sempre inicia a conexão).
2. **Cliente** envia: `Seu ID` + `Resumo do Buffer (JSON)`.
3. **Servidor** recebe os dados, processa e envia de volta: `Seu ID` + `Resumo do Buffer (JSON)`.
4. **Servidor** analisa o resumo do Cliente e envia as mensagens que o Cliente ainda não possui. Finaliza com uma linha vazia.
5. **Cliente** recebe as mensagens do Servidor.
6. **Cliente** analisa o resumo do Servidor e envia as mensagens que o Servidor ainda não possui. Finaliza com uma linha vazia.
7. Conexão é encerrada.

> **Nota de Tolerância a Falhas:** Cada operação de I/O de rede possui um *timeout* rígido de 10 segundos.

## 📝 Cálculo das Métricas

O script `compute_metrics.py` lê os artefatos gerados na pasta `logs/` para determinar:

* **Taxa de entrega:** `(Mensagens entregues / Mensagens injetadas) * 100`
* **Latência média:** Diferença de tempo exata (em segundos) entre a injeção da mensagem e o recebimento no nó destino.
* **Overhead:** `(Total de transmissões na rede / Total de entregas únicas)`

## 🎯 Exemplo de Saída Esperada

```
========== RELATÓRIO DTN ==========
Mensagens injectadas: 3
Mensagens entregues: 3
Taxa de entrega: 100.0%
Latência média: 4.52s
Overhead (transmissões/entrega): 2.33
====================================
```

## 🧹 Limpar Tudo

```bash
docker-compose down
rm -rf logs/*.log
```