import type {ServerEvents} from '@shared/types/ServerEvents';
import type {FastifyReply} from 'fastify';

import {createLogger} from '../util/logger';

const logger = createLogger('server-event');

class ServerEvent {
  reply: FastifyReply;

  constructor(reply: FastifyReply) {
    this.reply = reply;
  }

  emit<T extends keyof ServerEvents>(id: number, eventType: T, data: ServerEvents[T]) {
    this.reply.sse
      .send({
        id: `${id}`,
        event: eventType,
        data: data,
      })
      .catch((error) => {
        logger.warn({err: error, eventType}, 'Failed to send server event');
      });
  }
}

export default ServerEvent;
