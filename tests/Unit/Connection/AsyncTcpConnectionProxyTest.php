<?php

use Symfony\Component\Process\PhpProcess;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;

/**
 * Runs a proxy that answers each read with the next scripted reply (a list of pieces written 50ms apart),
 * drives the client through an event loop and returns what the client made of it. After the last reply the
 * proxy reads once more and hangs up, 'hold' seconds later. 'delay' microseconds pass before each reply.
 *
 * @param list<list<string>> $replies
 * @return array{status: int, error: ?string, data: string, blocked: float}
 */
function proxyTestConnect(string $property, array $replies, bool $waitForData = false, array $options = []): array
{
    $hold = (int)($options['hold'] ?? 0);
    $delay = (int)($options['delay'] ?? 0);
    $encoded = var_export(array_map(static fn (array $pieces): array => array_map(bin2hex(...), $pieces), $replies), true);
    $proxy = new PhpProcess(<<<PHP
        <?php
        \$server = stream_socket_server('tcp://127.0.0.1:0');
        echo stream_socket_get_name(\$server, false), "\n";
        \$peer = stream_socket_accept(\$server, 10);
        foreach ($encoded as \$pieces) {
            fread(\$peer, 1024);
            usleep($delay);
            foreach (\$pieces as \$i => \$piece) {
                \$i && usleep(50000);
                fwrite(\$peer, hex2bin(\$piece));
            }
        }
        fread(\$peer, 1024);
        sleep($hold);
        PHP
    );
    $proxy->start();
    $proxy->waitUntil(static fn (string $type, string $output): bool => str_contains($output, "\n"));

    $loop = new Select();
    $connection = new AsyncTcpConnection('tcp://' . ($options['host'] ?? 'example.invalid') . ':80');
    (new ReflectionProperty(TcpConnection::class, 'eventLoop'))->setValue($connection, $loop);
    $connection->$property = trim($proxy->getOutput());
    $connection->proxySocks5Username = $options['username'] ?? '';
    $result = ['status' => 0, 'error' => null, 'data' => ''];
    $connection->onError = static function ($connection, int $code, string $message) use (&$result, $loop): void {
        $result['error'] = $message;
        $loop->stop();
    };
    $connection->onConnect = static function () use ($loop, $waitForData): void {
        $waitForData || $loop->stop();
    };
    $connection->onMessage = static function ($connection, string $data) use (&$result, $loop): void {
        $result['data'] .= $data;
        $loop->stop();
    };
    // The longest a single callback kept the loop busy: a blocking read of the proxy's reply shows up here.
    $blocked = 0.0;
    $last = microtime(true);
    $loop->repeat(0.005, static function () use (&$blocked, &$last): void {
        $now = microtime(true);
        $blocked = max($blocked, $now - $last);
        $last = $now;
    });
    $loop->delay(5, $loop->stop(...));
    $connection->connect();
    $loop->run();
    // The loop may stop inside the very callback that blocked, before the timer could notice.
    $blocked = max($blocked, microtime(true) - $last);
    $result['status'] = $connection->getStatus();
    $connection->destroy();
    $proxy->stop(0);

    return $result + ['blocked' => $blocked];
}

it('fails the connection when the proxy refuses or answers nonsense', function (string $property, array $replies, string $error, array $options = []) {
    $result = proxyTestConnect($property, $replies, false, $options);
    expect($result['status'])->toBe(TcpConnection::STATUS_CLOSED)
        ->and($result['error'])->toBe($error);
})->with([
    'socks5 refuses the target' => ['proxySocks5', [["\x05\x00"], ["\x05\x05\x00\x01\x00\x00\x00\x00\x00\x00"]], 'SOCKS5 connect failed: reply code 5'],
    'socks5 accepts no offered method' => ['proxySocks5', [["\x05\xff"]], 'SOCKS5 authentication method negotiation failed'],
    'socks5 rejects the credentials' => ['proxySocks5', [["\x05\x02"], ["\x01\x01"]], 'SOCKS5 authentication failed', ['username' => 'u']],
    'socks5 peer is not a socks5 proxy' => ['proxySocks5', [["HTTP/1.1 400 Bad Request\r\n\r\n"]], 'SOCKS5 authentication method negotiation failed'],
    'socks5 host longer than its length byte' => ['proxySocks5', [], 'SOCKS5 host, username and password are limited to 255 bytes each', ['host' => str_repeat('a', 60) . '.' . str_repeat('b', 60) . '.' . str_repeat('c', 60) . '.' . str_repeat('d', 60) . '.' . str_repeat('e', 20)]],
    'http proxy answers without a status line' => ['proxyHttp', [["nope\r\n\r\n"]], 'Proxy CONNECT failed: invalid response'],
    'http proxy denies' => ['proxyHttp', [["HTTP/1.1 403 Forbidden\r\n\r\n"]], 'Proxy CONNECT failed: 403 Forbidden'],
    'proxy hangs up' => ['proxyHttp', [], 'proxy closed the connection'],
])->skipOnWindows();

it('establishes the connection when the proxy accepts', function (string $property, array $replies, array $options = []) {
    $result = proxyTestConnect($property, $replies, false, $options);
    expect($result['error'])->toBeNull()
        ->and($result['status'])->toBe(TcpConnection::STATUS_ESTABLISHED);
})->with([
    'socks5' => ['proxySocks5', [["\x05\x00"], ["\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"]]],
    'socks5 with credentials' => ['proxySocks5', [["\x05\x02"], ["\x01\x00"], ["\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"]], ['username' => 'u']],
    'socks5 picks no authentication although credentials were offered' => ['proxySocks5', [["\x05\x00"], ["\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"]], ['username' => 'u']],
    'http' => ['proxyHttp', [["HTTP/1.1 200 Connection established\r\n\r\n"]]],
])->skipOnWindows();

it('takes the proxy reply and nothing more, however it is split', function (string $property, array $replies) {
    // "hello" follows the reply directly: it comes from the remote host and belongs to the application.
    $result = proxyTestConnect($property, $replies, true);
    expect($result['error'])->toBeNull()
        ->and($result['data'])->toBe('hello');
})->with([
    'socks5, domain address, in one write' => ['proxySocks5', [["\x05\x00"], ["\x05\x00\x00\x03\x03abc\x00\x50hello"]]],
    'socks5, ipv6 address, in pieces' => ['proxySocks5', [["\x05", "\x00"], ["\x05\x00\x00", "\x04" . str_repeat("\x00", 10), str_repeat("\x00", 8) . 'hello']]],
    'http, headers past 512 bytes' => ['proxyHttp', [["HTTP/1.1 200 OK\r\nX-Pad: " . str_repeat('p', 900) . "\r\n\r\nhello"]]],
    'http, end of headers split across writes' => ['proxyHttp', [["HTTP/1.1 200 OK\r\nVia: x\r\n\r", "\nhello"]]],
])->skipOnWindows();

it('does not block the event loop while the proxy is slow', function () {
    $result = proxyTestConnect('proxyHttp', [["HTTP/1.1 200 OK\r\n", "X-A: 1\r\n", "\r\n"]], false, ['delay' => 300000]);
    expect($result['error'])->toBeNull()
        ->and($result['status'])->toBe(TcpConnection::STATUS_ESTABLISHED)
        // The reply starts after 300ms; a blocking read would keep the loop busy for all of that.
        ->and($result['blocked'])->toBeLessThan(0.1);
})->skipOnWindows();

it('gives up on a proxy that never answers', function () {
    $timeout = ini_set('default_socket_timeout', '1');
    try {
        $result = proxyTestConnect('proxyHttp', [], false, ['hold' => 4]);
    } finally {
        ini_set('default_socket_timeout', (string)$timeout);
    }
    expect($result['status'])->toBe(TcpConnection::STATUS_CLOSED)
        ->and($result['error'])->toBe('proxy did not answer within 1 seconds');
})->skipOnWindows();
