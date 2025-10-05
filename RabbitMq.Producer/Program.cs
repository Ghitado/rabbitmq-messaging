using RabbitMQ.Client;
using System.Text;

Console.WriteLine("Producer");

var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

await channel.ExchangeDeclareAsync(
	exchange: "messages-exchange",
	durable: true,
	autoDelete: false,
	type: ExchangeType.Fanout);

await Task.Delay(10000);

for (int i = 0; i < 10; i++)
{
	var message = $"{DateTime.UtcNow} - {Guid.NewGuid()}";
	var body = Encoding.UTF8.GetBytes(message);

	await channel.BasicPublishAsync(
		exchange: "messages-exchange",
		routingKey: string.Empty,
		mandatory: true,
		basicProperties: new BasicProperties { Persistent = true },
		body: body);

	Console.WriteLine($"Sent: {message}");

	await Task.Delay(2000);
}