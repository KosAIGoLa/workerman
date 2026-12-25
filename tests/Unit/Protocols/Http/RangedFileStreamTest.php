<?php

use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;
use Workerman\Protocols\Http;
use Workerman\Protocols\Http\Response;

// Pumps the connection like an event loop would: the client reads, the server flushes its send buffer.
function rangedStreamPump(TcpConnection $connection, $client, callable $done): string
{
    $received = '';
    $deadline = microtime(true) + 10;
    while (!$done($received) && microtime(true) < $deadline) {
        $chunk = fread($client, 1048576);
        $received .= $chunk === false ? '' : $chunk;
        if (!$connection->bufferIsEmpty() && $connection->getStatus() !== TcpConnection::STATUS_CLOSED) {
            $connection->baseWrite();
        }
    }
    return $received;
}

it('closes the connection after a ranged file was streamed on it', function () {
    $file = tempnam(sys_get_temp_dir(), 'workerman.range-test.');
    file_put_contents($file, str_repeat('r', 5 * 1024 * 1024));
    $server = stream_socket_server('tcp://127.0.0.1:0');
    $client = stream_socket_client('tcp://' . stream_socket_get_name($server, false));
    stream_set_blocking($client, false);
    $connection = new TcpConnection(new Select(), stream_socket_accept($server));
    $connection->maxSendBufferSize = 64 * 1024 * 1024;

    try {
        // A range of 3MB: at least 2MB with an explicit length is streamed in pieces.
        $length = 3 * 1024 * 1024;
        Http::encode((new Response())->withFile($file, 1024, $length), $connection);
        $received = rangedStreamPump($connection, $client, fn (string $r) => strlen($r) - (int)strpos($r, "\r\n\r\n") - 4 >= $length);
        expect($received)->toStartWith('HTTP/1.1 206')
            ->and(strlen($received) - strpos($received, "\r\n\r\n") - 4)->toBe($length)
            ->and($connection->context->streamSending)->toBeFalse();

        // A later response that does not fit the socket buffer, sent with close(): the connection has to
        // be destroyed once it is flushed.
        $connection->close(str_repeat('x', 16 * 1024 * 1024), true);
        expect($connection->getStatus())->toBe(TcpConnection::STATUS_CLOSING);
        rangedStreamPump($connection, $client, fn () => $connection->getStatus() === TcpConnection::STATUS_CLOSED);
        expect($connection->getStatus())->toBe(TcpConnection::STATUS_CLOSED);
    } finally {
        $connection->destroy();
        fclose($client);
        fclose($server);
        unlink($file);
    }
});
