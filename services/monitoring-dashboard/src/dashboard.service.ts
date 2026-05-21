import { Injectable } from '@nestjs/common';

@Injectable()
export class DashboardService {
  private readonly targets: { name: string; url: string }[];

  constructor() {
    const defaultTargets = [
      { name: 'api-gateway', url: 'http://api-gateway:8080/metrics' },
      { name: 'order-1', url: 'http://order-service-1:3001/metrics' },
      { name: 'order-2', url: 'http://order-service-2:3001/metrics' },
      { name: 'order-3', url: 'http://order-service-3:3001/metrics' },
      { name: 'inventory-1', url: 'http://inventory-service-1:3002/metrics' },
      { name: 'inventory-2', url: 'http://inventory-service-2:3002/metrics' },
      { name: 'inventory-3', url: 'http://inventory-service-3:3002/metrics' },
      { name: 'inventory-4', url: 'http://inventory-service-4:3002/metrics' },
      { name: 'inventory-5', url: 'http://inventory-service-5:3002/metrics' },
      { name: 'notification-1', url: 'http://notification-service-1:3003/metrics' },
      { name: 'notification-2', url: 'http://notification-service-2:3003/metrics' },
      { name: 'notification-3', url: 'http://notification-service-3:3003/metrics' },
    ];

    if (process.env.METRICS_TARGETS) {
      this.targets = process.env.METRICS_TARGETS.split(';')
        .filter(Boolean)
        .map((entry) => {
          const [name, url] = entry.split('=');
          return { name: name.trim(), url: url.trim() };
        });
    } else {
      this.targets = defaultTargets;
    }
  }

  async aggregate() {
    const results = await Promise.all(
      this.targets.map(async (t) => {
        try {
          const res = await fetch(t.url, { signal: AbortSignal.timeout(3000) });
          const data = await res.json();
          return { name: t.name, ok: res.ok, data };
        } catch (err) {
          return {
            name: t.name,
            ok: false,
            error: (err as Error).message,
          };
        }
      }),
    );

    const queueBacklog = results
      .filter((r) => r.ok && r.data?.queues)
      .reduce(
        (acc, r) => {
          acc.main += r.data.queues.main ?? 0;
          acc.retry += r.data.queues.retry ?? 0;
          acc.dlq += r.data.queues.dlq ?? 0;
          return acc;
        },
        { main: 0, retry: 0, dlq: 0 },
      );

    return {
      timestamp: new Date().toISOString(),
      targets: results,
      summary: {
        services_up: results.filter((r) => r.ok).length,
        services_total: results.length,
        combined_queue_depth: queueBacklog,
      },
    };
  }
}
