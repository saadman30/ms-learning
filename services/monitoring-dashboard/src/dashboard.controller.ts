import { Controller, Get, Header } from '@nestjs/common';
import { DashboardService } from './dashboard.service';

@Controller()
export class DashboardController {
  constructor(private readonly dashboard: DashboardService) {}

  @Get()
  @Header('Content-Type', 'text/html')
  async html() {
    const data = await this.dashboard.aggregate();
    const pretty = JSON.stringify(data, null, 2);
    return `<!DOCTYPE html>
<html>
<head><title>Phase 4 — System Dashboard</title>
<style>body{font-family:monospace;background:#111;color:#eee;padding:1rem}pre{background:#1a1a1a;padding:1rem;border-radius:8px;overflow:auto}</style>
</head>
<body>
<h1>Distributed Systems Stress Lab</h1>
<p>Auto-refresh every 2s — <a href="/api">JSON API</a></p>
<pre id="data">${pretty.replace(/</g, '&lt;')}</pre>
<script>
async function refresh(){const r=await fetch('/api');const j=await r.json();document.getElementById('data').textContent=JSON.stringify(j,null,2);}
setInterval(refresh,2000);
</script>
</body></html>`;
  }

  @Get('api')
  api() {
    return this.dashboard.aggregate();
  }
}
