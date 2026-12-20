<?php

use Symfony\Component\Process\PhpProcess;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;

/**
 * Runs a proxy that answers each read with the next scripted reply, and returns what the client made of it.
 *
 * @param list<string> $replies
 * @return array{status: int, error: ?string}
 */
function proxyTestConnect(string $property, array $replies): array
{
    $encoded = var_export(array_map(bin2hex(...), $replies), true);
    $proxy = new PhpProcess(<<<PHP
        <?php
        \$server = stream_socket_server('tcp://127.0.0.1:0');
        echo stream_socket_get_name(\$server, false), "\n";
        \$peer = stream_socket_accept(\$server, 10);
        foreach ($encoded as \$reply) {
            fread(\$peer, 1024);
            fwrite(\$peer, hex2bin(\$reply));
        }
        fread(\$peer, 1024);
        PHP
    );
    $proxy->start();
    $proxy->waitUntil(static fn (string $type, string $output): bool => str_contains($output, "\n"));

    $connection = new AsyncTcpConnection('tcp://example.invalid:80');
    (new ReflectionProperty(TcpConnection::class, 'eventLoop'))->setValue($connection, new Select());
    $connection->$property = trim($proxy->getOutput());
    $error = null;
    $connection->onError = static function ($connection, int $code, string $message) use (&$error): void {
        $error = $message;
    };
    $connection->connect();
    $read = $except = null;
    $write = [$connection->getSocket()];
    stream_select($read, $write, $except, 5);
    $connection->checkConnection();
    $status = $connection->getStatus();
    $connection->destroy();
    $proxy->stop(0);

    return ['status' => $status, 'error' => $error];
}

it('fails the connection when the proxy refuses or answers nonsense', function (string $property, array $replies, string $error) {
    expect(proxyTestConnect($property, $replies))->toBe(['status' => TcpConnection::STATUS_CLOSED, 'error' => $error]);
})->with([
    'socks5 refuses the target' => ['proxySocks5', ["\x05\x00", "\x05\x05\x00\x01\x00\x00\x00\x00\x00\x00"], 'SOCKS5 connect failed: reply code 5'],
    'socks5 accepts no offered method' => ['proxySocks5', ["\x05\xff"], 'SOCKS5 authentication method negotiation failed'],
    'socks5 peer is not a socks5 proxy' => ['proxySocks5', ["HTTP/1.1 400 Bad Request\r\n\r\n"], 'SOCKS5 authentication method negotiation failed'],
    'http proxy answers without a status line' => ['proxyHttp', ["nope\r\n\r\n"], 'Proxy CONNECT failed: invalid response'],
    'http proxy denies' => ['proxyHttp', ["HTTP/1.1 403 Forbidden\r\n\r\n"], 'Proxy CONNECT failed: 403 Forbidden'],
])->skipOnWindows();

it('establishes the connection when the proxy accepts', function (string $property, array $replies) {
    expect(proxyTestConnect($property, $replies))->toBe(['status' => TcpConnection::STATUS_ESTABLISHED, 'error' => null]);
})->with([
    'socks5' => ['proxySocks5', ["\x05\x00", "\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"]],
    'http' => ['proxyHttp', ["HTTP/1.1 200 Connection established\r\n\r\n"]],
])->skipOnWindows();
