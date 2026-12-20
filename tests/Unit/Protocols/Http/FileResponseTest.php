<?php

use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;
use Workerman\Protocols\Http;
use Workerman\Protocols\Http\Response;

it('sends a file response as one intact message below and above the split threshold', function (int $size) {
    $file = tempnam(sys_get_temp_dir(), 'workerman.file-test.');
    $content = substr(str_repeat('0123456789abcdefghijklmnopqrstuvwxyz', intdiv($size, 36) + 1), 0, $size);
    file_put_contents($file, $content);
    $server = stream_socket_server('tcp://127.0.0.1:0');
    $client = stream_socket_client('tcp://' . stream_socket_get_name($server, false));
    stream_set_blocking($client, false);
    $connection = new TcpConnection(new Select(), stream_socket_accept($server));

    try {
        expect(Http::encode((new Response())->withFile($file), $connection))->toBe('');
        $received = '';
        $deadline = microtime(true) + 10;
        while (microtime(true) < $deadline) {
            $chunk = fread($client, 1048576);
            $received .= $chunk === false ? '' : $chunk;
            if (!$connection->bufferIsEmpty()) {
                $connection->baseWrite();
            } elseif (strlen($received) - (int)strpos($received, "\r\n\r\n") - 4 >= $size) {
                break;
            }
        }
        [$head, $body] = explode("\r\n\r\n", $received, 2);
        expect($head)->toStartWith('HTTP/1.1 200 OK')->toContain("Content-Length: $size")
            ->and(strlen($body))->toBe($size)
            ->and($body === $content)->toBeTrue();
    } finally {
        $connection->destroy();
        fclose($client);
        fclose($server);
        unlink($file);
    }
})->with([1024, 262143, 262144, 1900 * 1024]);
