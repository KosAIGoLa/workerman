<?php

use Workerman\Events\Select;

it('does not keep deleted timers until they are due', function () {
    $noop = static function (): void {};
    $loop = new Select();
    $scheduler = new ReflectionProperty(Select::class, 'scheduler');
    $fired = [];
    // Live timers, interleaved with ones that are deleted long before they would run.
    foreach ([0.30, 0.10, 0.20] as $delay) {
        $loop->delay($delay, function () use (&$fired, $delay) {
            $fired[] = $delay;
        });
        for ($i = 0; $i < 5000; $i++) {
            $loop->offDelay($loop->delay(60, $noop));
        }
    }
    $loop->repeat(0.13, function () use (&$fired) {
        $fired[] = 'repeat';
    });
    for ($i = 0; $i < 5000; $i++) {
        $loop->offRepeat($loop->repeat(60, $noop));
    }

    expect($loop->getTimerCount())->toBe(4)
        ->and($scheduler->getValue($loop)->count())->toBeLessThan(2000);

    $loop->delay(0.35, $loop->stop(...));
    $loop->run();
    // Every live timer survived the rebuilds and ran in order.
    expect($fired)->toBe([0.10, 'repeat', 0.20, 'repeat', 0.30]);
});

it('keeps a repeating timer that deletes many timers from inside its own callback', function () {
    $loop = new Select();
    $runs = 0;
    $noop = static function (): void {};
    $loop->repeat(0.01, function () use ($loop, &$runs, $noop) {
        $runs++;
        // Rebuilds the heap while this timer is out of it, waiting to be put back.
        for ($i = 0; $i < 3000; $i++) {
            $loop->offDelay($loop->delay(60, $noop));
        }
    });
    $loop->delay(0.055, $loop->stop(...));
    $loop->run();
    expect($runs)->toBeGreaterThanOrEqual(3);
});
