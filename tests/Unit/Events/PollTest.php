<?php

use Workerman\Events\Poll;

$skip = !class_exists(\Io\Poll\Context::class);

it('dispatches read, write and timer events', function () {
    $loop = new Poll();
    [$a, $b] = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
    $log = [];

    $loop->onWritable($a, function ($stream) use ($loop, &$log) {
        $log[] = 'write';
        $loop->offWritable($stream);
        fwrite($stream, 'ping');
    });
    // Read and write listeners on the same stream share one watcher.
    $loop->onReadable($a, function ($stream) use (&$log) {
        $log[] = 'read:' . fread($stream, 10);
    });
    $loop->onReadable($b, function ($stream) use ($loop, &$log) {
        $log[] = 'read:' . fread($stream, 10);
        $loop->offReadable($stream);
        fwrite($stream, 'pong');
    });
    $loop->delay(0.05, function () use ($loop, &$log) {
        $log[] = 'timer';
        $loop->stop();
    });
    $loop->run();

    expect($log)->toBe(['write', 'read:ping', 'read:pong', 'timer']);
})->skip($skip, 'Io\Poll needs PHP 8.6+');

it('reports a closed peer to the read listener and stops after offReadable', function () {
    $loop = new Poll();
    [$a, $b] = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
    $calls = 0;

    $loop->onReadable($a, function ($stream) use ($loop, &$calls) {
        $calls++;
        expect(fread($stream, 10))->toBe('')->and(feof($stream))->toBeTrue();
        expect($loop->offReadable($stream))->toBeTrue()->and($loop->offReadable($stream))->toBeFalse();
        fclose($stream);
    });
    fclose($b);
    $loop->delay(0.05, fn () => $loop->stop());
    $loop->run();

    expect($calls)->toBe(1);
})->skip($skip, 'Io\Poll needs PHP 8.6+');
