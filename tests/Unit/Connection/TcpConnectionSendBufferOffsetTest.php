<?php

use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;

it('delivers every byte in order across partial writes and appends', function () {
    $server = stream_socket_server('tcp://127.0.0.1:0');
    $client = stream_socket_client('tcp://' . stream_socket_get_name($server, false));
    $accepted = stream_socket_accept($server);
    stream_set_blocking($client, false);

    $connection = new TcpConnection(new Select(), $accepted);
    $connection->maxSendBufferSize = PHP_INT_MAX;
    $first = random_bytes(8 * 1024 * 1024);
    $sent = $first;
    $received = '';
    // Larger than the kernel buffer, so the first write is partial and the rest is queued.
    expect($connection->send($first, true))->toBeNull()
        ->and($connection->getSendBufferQueueSize())->toBeGreaterThan(0)->toBeLessThan(strlen($first));

    $appends = 0;
    $deadline = microtime(true) + 10;
    while (!$connection->bufferIsEmpty() && microtime(true) < $deadline) {
        while (($chunk = fread($client, 65536)) !== '' && $chunk !== false) {
            $received .= $chunk;
        }
        $connection->baseWrite();
        // Append while a written prefix is still held, both before and after it is half of the buffer.
        if ($appends < 40 && !$connection->bufferIsEmpty()) {
            $more = random_bytes(100000);
            $connection->send($more, true);
            $sent .= $more;
            $appends++;
        }
        expect($connection->getSendBufferQueueSize())->toBe(strlen($sent) - $connection->bytesWritten);
    }
    $deadline = microtime(true) + 10;
    while (strlen($received) < strlen($sent) && microtime(true) < $deadline) {
        $chunk = fread($client, 65536);
        $received .= $chunk === false ? '' : $chunk;
    }

    expect($appends)->toBeGreaterThan(0)
        ->and($connection->getSendBufferQueueSize())->toBe(0)
        ->and(strlen($received))->toBe(strlen($sent))
        ->and($received === $sent)->toBeTrue();
    $connection->destroy();
    fclose($client);
    fclose($server);
});
