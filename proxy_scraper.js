require('dotenv').config();
const axios = require('axios');
const fs = require('fs');
const { HttpProxyAgent } = require('http-proxy-agent');
const { HttpsProxyAgent } = require('https-proxy-agent');
const { SocksProxyAgent } = require('socks-proxy-agent');

// ============================================
// СЕКРЕТЫ — ТОЛЬКО ЧЕРЕЗ ENV, НЕ ХАРДКОДИТЬ!
// Запуск:
//   GITHUB_TOKEN=xxx WEBHOOK_URL=https://discord.com/api/webhooks/... node proxy_checker.js
// ============================================
const GITHUB_TOKEN = process.env.GITHUB_TOKEN || '';
const WEBHOOK_URL = process.env.WEBHOOK_URL || '';

// КОНФИГ
const CONCURRENCY = 1200;      // сколько проверок одновременно (замена "воркеров")
const TIMEOUT = 3000;         // мс на попытку
const TEST_URL = 'http://httpbin.org/ip';
const OUTPUT_FILE = 'workproxy.txt';

// ============================================
// Простой асинхронный пул с ограничением параллелизма
// (эффективнее worker_threads для I/O-bound задач: без накладных
// расходов на создание потоков и сериализацию сообщений)
// ============================================
async function asyncPool(items, worker, concurrency) {
    const results = new Array(items.length);
    let index = 0;
    let completed = 0;

    async function runNext() {
        while (index < items.length) {
            const current = index++;
            try {
                results[current] = await worker(items[current], current);
            } catch (e) {
                results[current] = null;
            }
            completed++;
        }
    }

    const runners = Array.from({ length: Math.min(concurrency, items.length) }, runNext);
    await Promise.all(runners);
    return results;
}

// ============================================
// Проверка одного прокси
// ============================================
function buildAgent(scheme, host, port) {
    const proxyUrl = `${scheme}://${host}:${port}`;
    if (scheme === 'socks4' || scheme === 'socks5') {
        const agent = new SocksProxyAgent(proxyUrl);
        return { httpAgent: agent, httpsAgent: agent };
    }
    // http/https proxy
    return {
        httpAgent: new HttpProxyAgent(proxyUrl),
        httpsAgent: new HttpsProxyAgent(proxyUrl)
    };
}

async function tryScheme(scheme, host, port, ipPort, testUrl, timeout) {
    const start = Date.now();
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeout);
    try {
        const { httpAgent, httpsAgent } = buildAgent(scheme, host, port);
        const response = await axios.get(testUrl, {
            httpAgent,
            httpsAgent,
            proxy: false, // важно: отключаем встроенную обработку proxy у axios, используем агенты
            timeout,
            signal: controller.signal,
            headers: { 'User-Agent': 'Mozilla/5.0' }
        });
        if (response.status === 200) {
            const elapsed = Math.round(((Date.now() - start) / 1000) * 100) / 100;
            return { ipPort, scheme, elapsed };
        }
        throw new Error('bad status');
    } finally {
        clearTimeout(timer);
    }
}

async function checkProxy(ipPort, testUrl, timeout) {
    if (!ipPort || !ipPort.includes(':')) return null;
    const [host, port] = ipPort.split(':');
    if (!host || !port) return null;

    const schemes = ['http', 'socks5', 'socks4'];

    try {
        // Пробуем все схемы ОДНОВРЕМЕННО — берём первую, которая ответит.
        // Это убирает 3x множитель на таймаутах для мёртвых прокси:
        // худший случай теперь ~= timeout, а не 3*timeout.
        return await Promise.any(
            schemes.map(scheme => tryScheme(scheme, host, port, ipPort, testUrl, timeout))
        );
    } catch (e) {
        // AggregateError — все схемы упали
        return null;
    }
}

// ============================================
// Скрапинг списков прокси с GitHub (тоже параллельно)
// ============================================
const REPOS = [
    'TheSpeedX/PROXY-List',
    'TheSpeedX/SOCKS-List',
    'clarketm/proxy-list',
    'monosans/proxy-list',
    'ShiftyTR/Proxy-List',
    'jetkai/proxy-list',
    'mmpx12/proxy-list',
    'proxifly/free-proxy-list',
    'hookzof/socks5_list',
    'roosterkid/openproxylist',
    'Zaeem20/FREE_PROXIES_LIST'
];

function ghHeaders() {
    return {
        Authorization: GITHUB_TOKEN ? `Bearer ${GITHUB_TOKEN}` : undefined,
        'User-Agent': 'proxy-scraper'
    };
}

async function getDefaultBranch(repo) {
    const { data } = await axios.get(`https://api.github.com/repos/${repo}`, { headers: ghHeaders() });
    return data.default_branch;
}

async function listFiles(repo, branch) {
    const { data } = await axios.get(
        `https://api.github.com/repos/${repo}/git/trees/${branch}?recursive=1`,
        { headers: ghHeaders() }
    );
    return data.tree
        .filter(item => item.type === 'blob')
        .map(item => item.path)
        .filter(path => /\.(txt|csv|md|json)$/.test(path))
        .filter(path => /(proxy|socks|http|https|list)/i.test(path))
        .slice(0, 60);
}

async function downloadFile(repo, branch, path) {
    const url = `https://raw.githubusercontent.com/${repo}/${branch}/${path}`;
    const { data } = await axios.get(url);
    return data;
}

async function scrapeProxies() {
    const found = new Set();

    for (const repo of REPOS) {
        console.log(`[*] ${repo}`);
        try {
            const branch = await getDefaultBranch(repo);
            if (!branch) continue;

            const files = await listFiles(repo, branch);
            console.log(`  [i] Найдено файлов: ${files.length}`);

            // Файлы одного репозитория качаем параллельно (пул), чтобы не ждать по одному
            await asyncPool(files, async (file) => {
                try {
                    const text = await downloadFile(repo, branch, file);
                    const matches = String(text).match(/\b((?:\d{1,3}\.){3}\d{1,3}):(\d{2,5})\b/g);
                    if (matches) {
                        const before = found.size;
                        matches.forEach(m => found.add(m));
                        const added = found.size - before;
                        if (added > 0) console.log(`  [+] ${file}: +${added} прокси`);
                    }
                } catch (e) {
                    // игнорируем ошибки отдельных файлов
                }
            }, 20);
        } catch (e) {
            console.log(`  [!] Ошибка: ${e.message}`);
        }
    }

    console.log(`[*] Всего собрано уникальных прокси: ${found.size}`);
    return Array.from(found);
}

// ============================================
// Webhook
// ============================================
async function sendWebhook(message) {
    if (!WEBHOOK_URL) return;
    try {
        await axios.post(WEBHOOK_URL, { content: message });
        console.log('[+] Отправлено уведомление в Discord');
    } catch (e) {
        console.log('[!] Ошибка отправки уведомления:', e.message);
    }
}

async function sendWebhookResult(working, total) {
    if (working.length === 0) {
        await sendWebhook(`Сканирование завершено. Рабочих прокси не найдено из ${total} проверенных.`);
        return;
    }
    let message = `Найдено ${working.length} рабочих прокси из ${total}\n\n`;
    for (const w of working.slice(0, 20)) {
        message += `${w.scheme}://${w.ipPort} - ${w.elapsed}s\n`;
    }
    if (working.length > 20) message += `\n... и ещё ${working.length - 20} прокси`;
    await sendWebhook(message);
}

// ============================================
// MAIN
// ============================================
async function main() {
    console.log('[*] Начинаю скрапинг прокси...');
    const proxies = await scrapeProxies();
    console.log(`[*] Найдено ${proxies.length} прокси`);

    if (proxies.length === 0) {
        console.log('[!] Прокси не найдены. Проверь токен/сеть.');
        return;
    }

    const estimatedSeconds = Math.ceil((proxies.length / CONCURRENCY) * (TIMEOUT / 1000) * 1.15);
    await sendWebhook(
        `Начинаю сканирование ${proxies.length} прокси\n` +
        `Параллелизм: ${CONCURRENCY}, таймаут: ${TIMEOUT / 1000}с\n` +
        `Примерное время: ~${Math.ceil(estimatedSeconds / 60)} мин`
    );

    let done = 0;
    const total = proxies.length;
    const startTime = Date.now();

    const results = await asyncPool(proxies, async (ipPort) => {
        const result = await checkProxy(ipPort, TEST_URL, TIMEOUT);
        done++;
        if (result) {
            console.log(`  [OK] ${result.ipPort.padEnd(22)} ${result.scheme.padEnd(6)} ${result.elapsed}s   (${done}/${total})`);
        } else if (done % 200 === 0) {
            console.log(`  ... проверено ${done}/${total}`);
        }
        return result;
    }, CONCURRENCY);

    const working = results.filter(Boolean);
    const totalTime = Math.round((Date.now() - startTime) / 1000);

    console.log(`\n[*] Проверка завершена за ${totalTime}с. Найдено ${working.length} рабочих прокси`);

    if (working.length > 0) {
        fs.writeFileSync(
            OUTPUT_FILE,
            working
                .sort((a, b) => a.elapsed - b.elapsed)
                .map(w => `${w.scheme}://${w.ipPort}  # ${w.elapsed}s`)
                .join('\n')
        );
        console.log(`[+] Сохранено в ${OUTPUT_FILE}`);
    }

    await sendWebhookResult(working, total);
}

main().catch(console.error);