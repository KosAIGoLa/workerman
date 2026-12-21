<?php
/**
 * This file is part of workerman.
 *
 * Licensed under The MIT License
 * For full copyright and license information, please see the MIT-LICENSE.txt
 * Redistributions of files must retain the above copyright notice.
 *
 * @author    walkor<walkor@workerman.net>
 * @copyright walkor<walkor@workerman.net>
 * @link      http://www.workerman.net/
 * @license   http://www.opensource.org/licenses/mit-license.php MIT License
 */

declare(strict_types=1);

namespace Workerman\Events;

use Io\Poll\Context;
use Io\Poll\Event as PollEvent;
use Io\Poll\FailedPollOperationException;
use Io\Poll\FailedPollWaitException;
use Io\Poll\Watcher;
use StreamPollHandle;
use Time\Duration;
use function max;

/**
 * Io\Poll eventloop: epoll/kqueue from PHP core on PHP 8.6+.
 * Below 8.6 Io\Poll only exists as a polyfill over stream_select(), which costs more than calling
 * stream_select() directly, so this loop then runs as Select (same speed, same 1024 connections limit).
 * Timers and signals are the ones of Select, only the waiting for streams differs.
 */
final class Poll extends Select
{
    /**
     * Null below PHP 8.6, where everything is left to Select.
     *
     * @var ?Context
     */
    private ?Context $context = null;

    /**
     * One watcher per stream, Io\Poll refuses to watch a stream twice.
     *
     * @var array<int, Watcher>
     */
    private array $watchers = [];

    /**
     * Construct.
     */
    public function __construct()
    {
        parent::__construct();
        if (PHP_VERSION_ID >= 80600) {
            $this->context = new Context();
        }
    }

    /**
     * {@inheritdoc}
     */
    public function onReadable($stream, callable $func): void
    {
        if ($this->context === null) {
            parent::onReadable($stream, $func);
            return;
        }
        $fdKey = (int)$stream;
        $this->readEvents[$fdKey] = $func;
        $this->readFds[$fdKey] = $stream;
        $this->watch($stream);
    }

    /**
     * {@inheritdoc}
     */
    public function offReadable($stream): bool
    {
        $removed = parent::offReadable($stream);
        $removed && $this->watch($stream);
        return $removed;
    }

    /**
     * {@inheritdoc}
     */
    public function onWritable($stream, callable $func): void
    {
        if ($this->context === null) {
            parent::onWritable($stream, $func);
            return;
        }
        $fdKey = (int)$stream;
        $this->writeEvents[$fdKey] = $func;
        $this->writeFds[$fdKey] = $stream;
        $this->watch($stream);
    }

    /**
     * {@inheritdoc}
     */
    public function offWritable($stream): bool
    {
        $removed = parent::offWritable($stream);
        $removed && $this->watch($stream);
        return $removed;
    }

    /**
     * Make the watcher of a stream match its read/write listeners.
     *
     * @param resource $stream
     * @return void
     */
    private function watch($stream): void
    {
        if ($this->context === null) {
            return;
        }
        $fdKey = (int)$stream;
        $events = [];
        if (isset($this->readEvents[$fdKey])) {
            $events[] = PollEvent::Read;
        }
        if (isset($this->writeEvents[$fdKey])) {
            $events[] = PollEvent::Write;
        }
        $watcher = $this->watchers[$fdKey] ?? null;
        if (!$events) {
            unset($this->watchers[$fdKey]);
            if ($watcher?->isActive()) {
                $watcher->remove();
            }
            return;
        }
        if ($watcher?->isActive()) {
            $watcher->modifyEvents($events);
            return;
        }
        $this->watchers[$fdKey] = $this->context->add(new StreamPollHandle($stream), $events, $fdKey);
    }

    /**
     * {@inheritdoc}
     */
    public function run(): void
    {
        if ($this->context === null) {
            parent::run();
            return;
        }
        while ($this->running) {
            try {
                $watchers = $this->context->wait(Duration::fromMicroseconds(max($this->selectTimeout, 0)));
            } catch (FailedPollWaitException $e) {
                // Only a signal is expected here, any other failure would repeat on every turn.
                if ($e->getCode() !== FailedPollOperationException::ERROR_INTERRUPTED) {
                    throw $e;
                }
                $watchers = [];
            }

            foreach ($watchers as $watcher) {
                $fdKey = $watcher->getData();
                // Errors and hang-ups go to both listeners, as stream_select() reports them: the read sees
                // EOF and the write fails, so the connection is closed by whoever is listening.
                $failed = $watcher->hasTriggered(PollEvent::Error) || $watcher->hasTriggered(PollEvent::HangUp);
                if (($failed || $watcher->hasTriggered(PollEvent::Read)) && isset($this->readEvents[$fdKey])) {
                    $this->readEvents[$fdKey]($this->readFds[$fdKey]);
                }
                if (($failed || $watcher->hasTriggered(PollEvent::Write)) && isset($this->writeEvents[$fdKey])) {
                    $this->writeEvents[$fdKey]($this->writeFds[$fdKey]);
                }
            }

            $this->runTimersAndSignals();
        }
    }

    /**
     * {@inheritdoc}
     */
    public function stop(): void
    {
        parent::stop();
        foreach ($this->watchers as $watcher) {
            if ($watcher->isActive()) {
                $watcher->remove();
            }
        }
        $this->watchers = [];
    }
}
