# Arquitetura – Venda de ingressos de alta concorrência (C# / .NET 8)

![Diagrama de arquitetura](arquitetura.png)

## Problema

Muito mais acessos simultâneos do que ingressos disponíveis. O sistema precisa:

1. aguentar o pico de acessos sem cair;
2. **nunca vender mais ingressos do que existem**;
3. ser **justo**: quem tem internet mais lenta não pode perder só por causa da velocidade.

## Visão geral do fluxo

1. **Borda (CDN + WAF):** o front é estático e fica em cache na CDN, então o pico de acessos não chega aos servidores. O WAF faz rate limit por IP/usuário, bloqueio de bots e CAPTCHA.
2. **Fila virtual:** ninguém vai direto para a compra.
   - Quem entra na sala de espera **antes da abertura** recebe uma posição **sorteada**. Assim, chegar 200 ms antes por ter internet melhor não dá vantagem.
   - Depois da abertura, vale a **ordem de chegada pelo horário do servidor**, guardada num Redis Sorted Set. Velocidade de conexão não influencia a posição.
   - O **controle de admissão** libera N usuários por segundo, conforme a capacidade dos serviços e o estoque restante. Cada liberado recebe um **token assinado (JWT)** com validade curta.
   - Quando o estoque é totalmente reservado, a fila para de liberar e avisa "esgotado", ou mantém uma lista de espera para reservas que expirarem.
3. **Aplicação (Kubernetes com autoscaling):** os serviços são stateless e escalam horizontalmente. O API Gateway só aceita requisições com token válido da fila e permite 1 sessão por CPF.
4. **Reserva (o ponto crítico):**
   - O estoque fica no **Redis** e a reserva é feita com um **script Lua atômico**, que decrementa só se o estoque for maior que zero. Isso elimina a condição de corrida, e **não existe venda acima do estoque**.
   - A reserva vira um *hold* com **TTL de 10 minutos**. Quem tem internet lenta tem tempo de sobra para preencher e pagar.
   - A reserva é gravada no **PostgreSQL**, que é a fonte da verdade, com `UNIQUE` por ingresso e lock otimista como segunda barreira.
5. **Pagamento assíncrono:**
   - O Serviço de Pagamento chama o gateway externo usando **idempotency key**, para não cobrar duas vezes.
   - A confirmação chega por **webhook**, e os eventos (aprovado, recusado, reserva expirada) passam pelo **Kafka**.
   - O Serviço de Pedidos confirma o pedido e o Serviço de Notificação envia o ingresso.
6. **Expiração:** um worker consome reservas expiradas ou recusadas e **devolve o ingresso ao estoque**. A fila então libera mais pessoas.

## Stack (.NET)

| Camada | Tecnologia |
|---|---|
| APIs | ASP.NET Core 8 (Minimal APIs), em containers no Kubernetes com HPA |
| Gateway | YARP (reverse proxy da Microsoft) validando o JWT da fila |
| Fila virtual | ASP.NET Core + SignalR (posição em tempo real) + Redis Sorted Set |
| Admissão / expiração / notificação | Workers com `BackgroundService` |
| Estoque | Redis via StackExchange.Redis, com script Lua atômico |
| Banco | SQL Server ou PostgreSQL com EF Core (concurrency token) |
| Mensageria | Kafka (Confluent.Kafka ou MassTransit) |
| Resiliência | Polly (retry, circuit breaker) nas chamadas ao gateway de pagamento |
| Observabilidade | OpenTelemetry, Serilog, Prometheus e Grafana |

## Reserva atômica em C#

```csharp
public class ReservationService(IConnectionMultiplexer redis)
{
    // Decrementa só se houver estoque e cria o hold com TTL, tudo atômico
    private const string Script = @"
        local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
        if stock <= 0 then return 0 end
        if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'EX', ARGV[2]) then
            redis.call('DECR', KEYS[1])
            return 1
        end
        return -1"; // -1 = usuário já tem reserva

    public async Task<int> ReserveAsync(string eventId, string userId)
    {
        var db = redis.GetDatabase();
        var result = (int)await db.ScriptEvaluateAsync(Script,
            new RedisKey[] { $"stock:{eventId}", $"hold:{eventId}:{userId}" },
            new RedisValue[] { userId, 600 }); // hold de 10 minutos
        return result; // 1 = reservado, 0 = esgotado, -1 = já reservado
    }
}
```

O script Lua roda de forma atômica no Redis. Mesmo com milhares de requisições ao mesmo tempo, o estoque nunca fica negativo, e cada usuário só consegue um hold.

## Garantias

| Requisito | Como é garantido |
|---|---|
| Aguentar o pico | CDN, fila virtual absorvendo a carga e autoscaling dos serviços |
| Não vender sem estoque | Decremento atômico no Redis + constraint `UNIQUE` no banco |
| Justiça com internet lenta | Sorteio na pré-fila, ordem pelo horário do servidor e hold de 10 min |
| Não cobrar duas vezes | Idempotency key no pagamento |
| Bots e cambistas | WAF, CAPTCHA, rate limit e 1 sessão por CPF |
| Ingresso não pago | TTL na reserva e worker de expiração devolvendo ao estoque |
