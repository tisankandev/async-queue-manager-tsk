// Only the core is loaded eagerly. Monitor needs express and socket.io, and the
// adapters need amqplib or a gRPC client, none of which most callers use. Those
// are lazy getters so requiring this package does not drag a web server and a
// message broker client into a process that just wants a task queue.
const TaskGraph = require('./lib/task-graph');
const QueueManager = require('./lib/queue-manager');
const AdaptiveConcurrency = require('./lib/adaptive-concurrency');

function loadOptional(name, modulePath, packages) {
  try {
    return require(modulePath);
  } catch (error) {
    if (error.code === 'MODULE_NOT_FOUND') {
      throw new Error(
        `${name} needs ${packages} installed. Run: npm install ${packages}`,
      );
    }
    throw error;
  }
}

module.exports = {
  TaskGraph,
  QueueManager,
  AdaptiveConcurrency,

  get Monitor() {
    return loadOptional('Monitor', './lib/monitor', 'express socket.io');
  },

  get adapters() {
    return {
      get RabbitMQAdapter() {
        return loadOptional(
          'RabbitMQAdapter',
          './lib/adapters/rabbitmq-adapter',
          'amqplib',
        );
      },
      get GRPCAdapter() {
        return loadOptional(
          'GRPCAdapter',
          './lib/adapters/grpc-adapter',
          '@grpc/grpc-js',
        );
      },
    };
  },
};
