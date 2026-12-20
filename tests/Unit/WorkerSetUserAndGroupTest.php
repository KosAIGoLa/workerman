<?php

use Workerman\Worker;

// The root side (exit 250 when the switch fails, RuntimeException at start for an unknown user) needs
// root and ends the process, so it is not covered here.
it('keeps running when a non-root process cannot switch user', function () {
    $logFile = Worker::$logFile;
    Worker::$logFile = sys_get_temp_dir() . '/workerman.user-test.' . getmypid() . '.log';
    try {
        $worker = new Worker();
        $worker->user = 'workerman-no-such-user';
        $worker->setUserAndGroup();
        expect(posix_getuid())->not->toBe(0)
            ->and(file_get_contents(Worker::$logFile))->toContain('User workerman-no-such-user not exists');
    } finally {
        @unlink(Worker::$logFile);
        Worker::$logFile = $logFile;
    }
})->skip(fn () => DIRECTORY_SEPARATOR !== '/' || posix_getuid() === 0, 'needs a non-root posix user');
