<?php

declare(strict_types=1);

use Workerman\Connection\TcpConnection;
use Workerman\Protocols\Http\Request;
use Workerman\Protocols\Http\Response;
use Workerman\Protocols\Http\ServerSentEvents;
use Workerman\Timer;
use Workerman\Worker;

require_once __DIR__ . '/vendor/autoload.php';

if (!defined('STDIN')) define('STDIN', fopen('php://stdin', 'r'));
if (!defined('STDOUT')) define('STDOUT', fopen('php://stdout', 'w'));
if (!defined('STDERR')) define('STDERR', fopen('php://stderr', 'w'));

$worker = new Worker('http://127.0.0.1:8080');

// Bigger than the 2MB threshold so Http::encode() streams it.
$bigFile = sprintf('%s/test-http-server-big.bin', sys_get_temp_dir());
file_put_contents($bigFile, str_repeat('0123456789abcdef', 512 * 1024));

$worker->onMessage = function (TcpConnection $connection, Request $request) use ($bigFile) {
    match ($request->path()) {
        '/' => $connection->send('Hello Chance'),
        '/get' => $connection->send(json_encode($request->get())),
        '/post' => $connection->send(json_encode($request->post())),
        '/header' => $connection->send($request->header('foo')),
        '/setSession' => (function () use ($connection, $request) {
            $request->session()->set('foo', 'bar');
            $connection->send('');
        })(),
        '/session' => $connection->send($request->session()->pull('foo')),
        '/sse' => (function () use ($connection) {
            $connection->send(new Response(200, ['Content-Type' => 'text/event-stream'], "\r\n"));
            $i = 0;
            $timer_id = Timer::add(0.001, function () use ($connection, &$timer_id, &$i) {
                if ($connection->getStatus() !== TcpConnection::STATUS_ESTABLISHED) {
                    Timer::del($timer_id);
                    return;
                }
                if ($i >= 5) {
                    Timer::del($timer_id);
                    $connection->close();
                    return;
                }
                $i++;
                $connection->send(new ServerSentEvents(['data' => "hello$i"]));
            });
        })(),
        '/file' => $connection->send(json_encode($request->file('file'))),
        '/bigfile-close' => $connection->close((new Response())->withFile($bigFile)),
        '/bigfile-end' => $connection->end((new Response())->withFile($bigFile)),
        '/bigfile-range-close' => $connection->close((new Response())->withFile($bigFile, 1, 3 * 1024 * 1024)),
        default => $connection->send(new Response(404, [], '404 not found'))
    };
};

Worker::$command = 'start';

Worker::$pidFile = sprintf('%s/test-http-server.pid', sys_get_temp_dir());
Worker::$logFile = sprintf('%s/test-http-server.log', sys_get_temp_dir());
Worker::runAll();
