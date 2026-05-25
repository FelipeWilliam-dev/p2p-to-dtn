import glob

deliveries = []
injections = 0
transmissions = 0

# Contar injecções
for fname in glob.glob("logs/injected_node*.log"):
    with open(fname) as f:
        injections += sum(1 for _ in f)

# Contar transmissões
for fname in glob.glob("logs/transmissions_node*.log"):
    with open(fname) as f:
        transmissions += sum(1 for _ in f)

# Processar entregas
for fname in glob.glob("logs/deliveries_node*.log"):
    with open(fname) as f:
        for line in f:
            parts = line.strip().split(',')
            if len(parts) == 3:
                msg_id, created, delivered = int(parts[0]), float(parts[1]), float(parts[2])
                deliveries.append((msg_id, created, delivered))

print("========== RELATÓRIO DTN ==========")
print(f"Mensagens injectadas: {injections}")
print(f"Mensagens entregues: {len(deliveries)}")
if injections > 0:
    delivery_rate = len(deliveries) / injections * 100
    print(f"Taxa de entrega: {delivery_rate:.1f}%")
    if len(deliveries) > 0:
        latencies = [d[2] - d[1] for d in deliveries]
        avg_latency = sum(latencies) / len(deliveries)
        overhead = transmissions / len(deliveries) if len(deliveries) > 0 else float('inf')
        print(f"Latência média: {avg_latency:.2f}s")
        print(f"Overhead (transmissões/entrega): {overhead:.2f}")
    else:
        print("Latência média: N/A")
        print("Overhead: N/A")
else:
    print("Nenhuma mensagem injectada.")
print("====================================")