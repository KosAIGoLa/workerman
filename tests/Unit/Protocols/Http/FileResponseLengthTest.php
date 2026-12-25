<?php

use Workerman\Connection\TcpConnection;
use Workerman\Events\Select;
use Workerman\Protocols\Http;
use Workerman\Protocols\Http\Response;

/**
 * Encodes a file response on a real connection and returns what the client receives.
 */
function fileResponseLengthSend(callable $prepare): string
{
    $file = tempnam(sys_get_temp_dir(), 'workerman.file-length-test.');
    file_put_contents($file, '0123456789');
    $server = stream_socket_server('tcp://127.0.0.1:0');
    $client = stream_socket_client('tcp://' . stream_socket_get_name($server, false));
    $connection = new TcpConnection(new Select(), stream_socket_accept($server));
    $connection->protocol = Http::class;
    try {
        Http::encode($prepare($file), $connection);
        stream_set_timeout($client, 2);
        return (string)fread($client, 65536);
    } finally {
        $connection->destroy();
        fclose($client);
        fclose($server);
        is_file($file) && unlink($file);
    }
}

it('answers 404 when the file is gone by the time it is sent', function () {
    $received = fileResponseLengthSend(function (string $file): Response {
        $response = (new Response())->withFile($file);
        unlink($file);
        return $response;
    });
    expect($received)->toStartWith('HTTP/1.1 404 ')->toContain('Content-Length: 22');
});

it('announces the length of what it sends', function (int $offset, int $length, string $status, string $body) {
    $received = fileResponseLengthSend(fn (string $file): Response => (new Response())->withFile($file, $offset, $length));
    expect($received)->toStartWith("HTTP/1.1 $status")
        ->toContain('Content-Length: ' . strlen($body) . "\r\n")
        ->toEndWith("\r\n\r\n$body");
})->with([
    'whole file' => [0, 0, '200 OK', '0123456789'],
    'range inside the file' => [2, 3, '206 Partial Content', '234'],
    'range reaching past the end' => [6, 100, '206 Partial Content', '6789'],
]);
