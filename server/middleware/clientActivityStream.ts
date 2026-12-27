import type {Operation} from 'fast-json-patch';
import type {FastifyReply, FastifyRequest} from 'fastify';
import type TypedEmitter from 'typed-emitter';
import type {EventMap} from 'typed-emitter';

import type {TransferHistory} from '../../shared/types/TransferData';
import type {DiskUsageSummary} from '../models/DiskUsage';
import DiskUsage from '../models/DiskUsage';
import ServerEvent from '../models/ServerEvent';
import {createLogger} from '../util/logger';
import {getRequiredAuthContext} from './authenticate';

const logger = createLogger('activity-stream');

export default async (req: FastifyRequest, reply: FastifyReply) => {
  const {services: serviceInstances, user} = getRequiredAuthContext(req);
  const client = user?.client?.client;
  const snapshotStartedAt = Date.now();

  logger.info({client, username: user?.username}, 'Starting activity stream snapshot');

  reply.sse.keepAlive();
  const serverEvent = new ServerEvent(reply);
  const fetchTorrentListStartedAt = Date.now();
  const fetchTorrentList = serviceInstances.torrentService.fetchTorrentList();
  fetchTorrentList.then(
    (torrentListSummary) => {
      logger.info(
        {
          elapsedMs: Date.now() - fetchTorrentListStartedAt,
          torrentCount: torrentListSummary ? Object.keys(torrentListSummary.torrents).length : null,
        },
        'Initial torrent list fetch resolved',
      );
    },
    (error) => {
      logger.warn(
        {err: error, elapsedMs: Date.now() - fetchTorrentListStartedAt},
        'Initial torrent list fetch rejected',
      );
    },
  );

  // Hook into events and stop listening when connection is closed
  const handleEvents = <T extends TypedEmitter<EventMap>>(
    emitter: T,
    event: Parameters<T['on']>[0],
    handler: Parameters<T['on']>[1],
  ) => {
    emitter.on(event, handler);
    reply.raw.on('close', () => {
      emitter.removeListener(event, handler);
    });
  };

  // Emit current state immediately on connection.
  serverEvent.emit(Date.now(), 'CLIENT_CONNECTIVITY_STATUS_CHANGE', {
    isConnected: serviceInstances.clientGatewayService?.errorCount === 0,
  });

  // Don't proceed if client connection setting is unusable
  if (serviceInstances.clientGatewayService == null) {
    logger.warn({client}, 'No client gateway service available; aborting activity stream snapshot');
    return;
  }

  // Client connection status change event
  handleEvents(serviceInstances.clientGatewayService, 'CLIENT_CONNECTION_STATE_CHANGE', (isConnected: boolean) => {
    serverEvent.emit(Date.now(), 'CLIENT_CONNECTIVITY_STATUS_CHANGE', {
      isConnected,
    });
  });

  logger.debug(
    {client, errorCount: serviceInstances.clientGatewayService.errorCount},
    'Checked client connection state before snapshot',
  );

  // Trigger a retry if client connection failed
  if (serviceInstances.clientGatewayService.errorCount !== 0) {
    logger.info(
      {client, errorCount: serviceInstances.clientGatewayService.errorCount},
      'Client connection has errors; triggering gateway retry',
    );
    serviceInstances.clientGatewayService.testGateway().catch((error) => {
      logger.warn({err: error, client}, 'Gateway retry from activity stream failed');
    });
  }

  // Transfer history
  await serviceInstances.historyService.getHistory().then(
    (snapshot) => {
      const {timestamps: lastTimestamps} = snapshot || {timestamps: []};
      const lastTimestamp = lastTimestamps[lastTimestamps.length - 1];

      if (snapshot != null && lastTimestamp != null) {
        serverEvent.emit(lastTimestamp, 'TRANSFER_HISTORY_FULL_UPDATE', snapshot);
      } else {
        const fallbackHistory: TransferHistory = {
          download: [0],
          upload: [0],
          timestamps: [Date.now()],
        };
        serverEvent.emit(Date.now(), 'TRANSFER_HISTORY_FULL_UPDATE', fallbackHistory);
      }

      logger.debug(
        {client, hasSnapshot: snapshot != null, elapsedMs: Date.now() - snapshotStartedAt},
        'Emitted transfer history snapshot',
      );
    },
    (error) => {
      logger.warn({err: error, client}, 'Failed to load transfer history snapshot');
    },
  );

  // Client capabilities, cached on the gateway until the connection is re-established,
  // together with the complete category and tag lists fetched once per connection.
  logger.debug({client}, 'Fetching client capabilities, categories, and tags');
  const [clientCapabilities, clientCategories, clientTags] = await Promise.all([
    serviceInstances.clientGatewayService.getCapabilities().catch((error): null => {
      logger.warn({err: error, client}, 'Failed to fetch client capabilities');
      return null;
    }),
    serviceInstances.clientGatewayService.getCategories().catch((error): Array<string> => {
      logger.warn({err: error, client}, 'Failed to fetch client categories');
      return [];
    }),
    serviceInstances.clientGatewayService.getTags().catch((error): null => {
      logger.warn({err: error, client}, 'Failed to fetch client tags');
      return null;
    }),
  ]);
  serverEvent.emit(Date.now(), 'CLIENT_CAPABILITIES_UPDATE', {
    capabilities: clientCapabilities,
    categories: clientCategories,
    tags: clientTags,
  });
  logger.debug(
    {
      client,
      hasCapabilities: clientCapabilities != null,
      categoryCount: clientCategories.length,
      tagCount: clientTags?.length ?? null,
      elapsedMs: Date.now() - snapshotStartedAt,
    },
    'Emitted client capabilities snapshot',
  );

  // Disk usage
  const disks = DiskUsage.getDiskUsage();
  serverEvent.emit(disks.id, 'DISK_USAGE_CHANGE', disks.disks);
  handleEvents(DiskUsage, 'DISK_USAGE_CHANGE', (diskUsageChange: DiskUsageSummary) => {
    serverEvent.emit(diskUsageChange.id, 'DISK_USAGE_CHANGE', diskUsageChange.disks);
  });

  // Torrent list
  logger.debug({client}, 'Waiting for initial torrent list fetch before emitting remaining snapshot');
  const torrentList = (await fetchTorrentList) || serviceInstances.torrentService.getTorrentListSummary();
  logger.info(
    {
      client,
      torrentCount: Object.keys(torrentList.torrents).length,
      elapsedMs: Date.now() - snapshotStartedAt,
    },
    'Emitting initial torrent list snapshot',
  );
  serverEvent.emit(torrentList.id, 'TORRENT_LIST_FULL_UPDATE', torrentList.torrents);
  handleEvents(
    serviceInstances.torrentService,
    'TORRENT_LIST_DIFF_CHANGE',
    ({id, diff}: {id: number; diff: Operation[]}) => {
      serverEvent.emit(id, 'TORRENT_LIST_DIFF_CHANGE', diff);
    },
  );

  // Torrent taxonomy
  const taxonomy = serviceInstances.taxonomyService.getTaxonomy();
  serverEvent.emit(taxonomy.id, 'TAXONOMY_FULL_UPDATE', taxonomy.taxonomy);
  handleEvents(serviceInstances.taxonomyService, 'TAXONOMY_DIFF_CHANGE', (payload) => {
    const {diff, id} = payload;
    serverEvent.emit(id, 'TAXONOMY_DIFF_CHANGE', diff);
  });

  // Transfer summary
  const transferSummary = serviceInstances.historyService.getTransferSummary();
  serverEvent.emit(transferSummary.id, 'TRANSFER_SUMMARY_FULL_UPDATE', transferSummary.transferSummary);
  handleEvents(serviceInstances.historyService, 'TRANSFER_SUMMARY_FULL_UPDATE', ({id, summary}) => {
    serverEvent.emit(id, 'TRANSFER_SUMMARY_FULL_UPDATE', summary);
  });

  // Notifications
  serverEvent.emit(
    Date.now(),
    'NOTIFICATION_COUNT_CHANGE',
    serviceInstances.notificationService.getNotificationCount(),
  );
  handleEvents(serviceInstances.notificationService, 'NOTIFICATION_COUNT_CHANGE', (payload) => {
    const {data, id} = payload;
    serverEvent.emit(id, 'NOTIFICATION_COUNT_CHANGE', data);
  });

  logger.info({client, elapsedMs: Date.now() - snapshotStartedAt}, 'Completed activity stream snapshot');
};
