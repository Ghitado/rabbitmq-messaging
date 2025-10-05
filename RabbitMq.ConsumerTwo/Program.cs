using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

Console.WriteLine("Consumer 2");

var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

await channel.ExchangeDeclareAsync(
	exchange: "messages-exchange",
	durable: true,
	autoDelete: false,
	type: ExchangeType.Fanout);

await channel.QueueDeclareAsync(
	queue: "messages-queue-2",
	durable: true,
	exclusive: false,
	autoDelete: false,
	arguments: null);

await channel.QueueBindAsync("messages-queue-2", "messages-exchange", string.Empty);

Console.WriteLine("Waiting for messages...");

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, eventArgs) =>
{
	byte[] body = eventArgs.Body.ToArray();
	string message = Encoding.UTF8.GetString(body);

	Console.WriteLine($"Received: {message}");

	await ((AsyncEventingBasicConsumer)sender).Channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false);
};

await channel.BasicConsumeAsync("messages-queue-2", autoAck: false, consumer);

Console.ReadLine();
