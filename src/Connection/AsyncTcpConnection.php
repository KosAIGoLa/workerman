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

namespace Workerman\Connection;

use Exception;
use RuntimeException;
use stdClass;
use Throwable;
use Workerman\Events\Swoole;
use Workerman\Timer;
use Workerman\Worker;
use function class_exists;
use function explode;
use function function_exists;
use function is_resource;
use function method_exists;
use function microtime;
use function parse_url;
use function socket_import_stream;
use function socket_set_option;
use function stream_context_create;
use function stream_set_blocking;
use function stream_set_read_buffer;
use function stream_socket_client;
use function stream_socket_get_name;
use function ucfirst;
use const DIRECTORY_SEPARATOR;
use const PHP_INT_MAX;
use const SO_KEEPALIVE;
use const SOL_SOCKET;
use const SOL_TCP;
use const STREAM_CLIENT_ASYNC_CONNECT;
use const TCP_NODELAY;

/**
 * AsyncTcpConnection.
 */
class AsyncTcpConnection extends TcpConnection
{
    /**
     * PHP built-in protocols.
     *
     * @var array<string, string>
     */
    public const BUILD_IN_TRANSPORTS = [
        'tcp' => 'tcp',
        'udp' => 'udp',
        'unix' => 'unix',
        'ssl' => 'ssl',
        'sslv2' => 'sslv2',
        'sslv3' => 'sslv3',
        'tls' => 'tls'
    ];

    /**
     * Emitted when socket connection is successfully established.
     *
     * @var ?callable
     */
    public $onConnect = null;

    /**
     * Emitted when websocket handshake completed (Only work when protocol is ws).
     *
     * @var ?callable
     */
    public $onWebSocketConnect = null;

    /**
     * Transport layer protocol.
     *
     * @var string
     */
    public string $transport = 'tcp';

    /**
     * Socks5 proxy.
     *
     * @var string
     */
    public string $proxySocks5 = '';

    /**
     * Http proxy.
     *
     * @var string
     */
    public string $proxyHttp = '';

    /**
     * Http proxy authorization header value.
     *
     * @var string
     */
    public string $proxyAuthorization = '';

    /**
     * Socks5 proxy username.
     *
     * @var string
     */
    public string $proxySocks5Username = '';

    /**
     * Socks5 proxy password.
     *
     * @var string
     */
    public string $proxySocks5Password = '';

    /**
     * Status.
     *
     * @var int
     */
    protected int $status = self::STATUS_INITIAL;

    /**
     * Proxy negotiation step being waited on: 'method', 'auth', 'connect' (SOCKS5) or 'http'; '' when none.
     *
     * @var string
     */
    private string $proxyStep = '';

    /**
     * Bytes of the proxy reply received so far.
     *
     * @var string
     */
    private string $proxyBuffer = '';

    /**
     * Timer that gives up on a proxy that does not answer.
     *
     * @var int
     */
    private int $proxyTimer = 0;

    /**
     * Remote host.
     *
     * @var string
     */
    protected string $remoteHost = '';

    /**
     * Remote port.
     *
     * @var int
     */
    protected int $remotePort = 80;

    /**
     * Connect start time.
     *
     * @var float
     */
    protected float $connectStartTime = 0;

    /**
     * Remote URI.
     *
     * @var string
     */
    protected string $remoteURI = '';

    /**
     * Context option.
     *
     * @var array
     */
    protected array $socketContext = [];

    /**
     * Reconnect timer.
     *
     * @var int
     */
    protected int $reconnectTimer = 0;

    /**
     * Construct.
     *
     * @param string $remoteAddress
     * @param array $socketContext
     */
    public function __construct(string $remoteAddress, array $socketContext = [])
    {
        $addressInfo = parse_url($remoteAddress);
        if (!$addressInfo) {
            [$scheme, $this->remoteAddress] = explode(':', $remoteAddress, 2);
            if ('unix' === strtolower($scheme)) {
                $this->remoteAddress = substr($remoteAddress, strpos($remoteAddress, '/') + 2);
            }
            if (!$this->remoteAddress) {
                throw new RuntimeException('Bad remoteAddress');
            }
        } else {
            $addressInfo['port'] ??= 0;
            $addressInfo['path'] ??= '/';
            if (!isset($addressInfo['query'])) {
                $addressInfo['query'] = '';
            } else {
                $addressInfo['query'] = '?' . $addressInfo['query'];
            }
            $this->remoteHost = $addressInfo['host'];
            $this->remotePort = $addressInfo['port'];
            $this->remoteURI = "{$addressInfo['path']}{$addressInfo['query']}";
            $scheme = $addressInfo['scheme'] ?? 'tcp';
            $this->remoteAddress = 'unix' === strtolower($scheme)
                ? substr($remoteAddress, strpos($remoteAddress, '/') + 2)
                : $this->remoteHost . ':' . $this->remotePort;
        }

        $this->id = $this->realId = self::$idRecorder++;
        if (PHP_INT_MAX === self::$idRecorder) {
            self::$idRecorder = 0;
        }
        // Check application layer protocol class.
        if (!isset(self::BUILD_IN_TRANSPORTS[$scheme])) {
            // Validate scheme contains only safe characters for class name resolution.
            if (!preg_match('/^[a-zA-Z][a-zA-Z0-9]*$/', $scheme)) {
                throw new RuntimeException("Invalid protocol scheme '$scheme'");
            }
            $scheme = ucfirst($scheme);
            $this->protocol = '\\Protocols\\' . $scheme;
            if (!class_exists($this->protocol)) {
                $this->protocol = "\\Workerman\\Protocols\\$scheme";
                if (!class_exists($this->protocol)) {
                    throw new RuntimeException("class \\Protocols\\$scheme not exist");
                }
            }
        } else {
            $this->transport = self::BUILD_IN_TRANSPORTS[$scheme];
        }

        // For statistics.
        ++self::$statistics['connection_count'];
        $this->maxSendBufferSize = self::$defaultMaxSendBufferSize;
        $this->maxPackageSize = self::$defaultMaxPackageSize;
        $this->socketContext = $socketContext;
        static::$connections[$this->realId] = $this;
        $this->context = new stdClass;
    }

    /**
     * Reconnect.
     *
     * @param int $after
     * @return void
     */
    public function reconnect(int $after = 0): void
    {
        $this->status = self::STATUS_INITIAL;
        static::$connections[$this->realId] = $this;
        if ($this->reconnectTimer) {
            Timer::del($this->reconnectTimer);
        }
        if ($after > 0) {
            $this->reconnectTimer = Timer::add($after, $this->connect(...), null, false);
            return;
        }
        $this->connect();
    }

    /**
     * Do connect.
     *
     * @return void
     */
    public function connect(): void
    {
        if ($this->status !== self::STATUS_INITIAL && $this->status !== self::STATUS_CLOSING &&
            $this->status !== self::STATUS_CLOSED) {
            return;
        }

        $this->eventLoop ??= Worker::getEventLoop();

        $this->status = self::STATUS_CONNECTING;
        $this->connectStartTime = microtime(true);
        if ($this->eventLoop instanceof Swoole) {
            // The Swoole hook turns stream_socket_client() into a blocking connect that yields to other coroutines
            // (DNS lookup included). A process-wide error handler installed around it would swallow every warning
            // those coroutines raise meanwhile, bypassing the application's handler; "@" is saved per coroutine.
            $this->socket = @$this->openSocket($errno, $err_str);
        } else {
            set_error_handler(static fn(...$args): bool => false);
            $this->socket = $this->openSocket($errno, $err_str);
            restore_error_handler();
        }
        // If failed attempt to emit onError callback.
        if (!$this->socket || !is_resource($this->socket)) {
            $this->emitError(static::CONNECT_FAIL, $err_str);
            if ($this->status === self::STATUS_CLOSING) {
                $this->destroy();
            }
            if ($this->status === self::STATUS_CLOSED) {
                $this->onConnect = null;
            }
            return;
        }

        $this->eventLoop ??= Worker::getEventLoop();

        // Add socket to global event loop waiting connection is successfully established or failed.
        $this->eventLoop->onWritable($this->socket, $this->checkConnection(...));
        // For windows.
        if (DIRECTORY_SEPARATOR === '\\' && method_exists($this->eventLoop, 'onExcept')) {
            $this->eventLoop->onExcept($this->socket, $this->checkConnection(...));
        }
    }

    /**
     * Open the client socket asynchronously.
     *
     * @param int|null $errno
     * @param string|null $errStr
     * @return resource|false
     */
    private function openSocket(?int &$errno, ?string &$errStr)
    {
        if ($this->transport === 'unix') {
            return stream_socket_client("$this->transport://$this->remoteAddress", $errno, $errStr, 0,
                STREAM_CLIENT_ASYNC_CONNECT);
        }
        if (!$this->remotePort) {
            $this->remotePort = $this->transport === 'ssl' ? 443 : 80;
            $this->remoteAddress = $this->remoteHost . ':' . $this->remotePort;
        }
        if ($this->proxySocks5) {
            $this->socketContext['ssl']['peer_name'] = $this->remoteHost;
            $context = stream_context_create($this->socketContext);
            return stream_socket_client("tcp://$this->proxySocks5", $errno, $errStr, 0, STREAM_CLIENT_ASYNC_CONNECT, $context);
        }
        if ($this->proxyHttp) {
            $this->socketContext['ssl']['peer_name'] = $this->remoteHost;
            $context = stream_context_create($this->socketContext);
            return stream_socket_client("tcp://$this->proxyHttp", $errno, $errStr, 0, STREAM_CLIENT_ASYNC_CONNECT, $context);
        }
        if ($this->socketContext) {
            $context = stream_context_create($this->socketContext);
            return stream_socket_client("tcp://$this->remoteHost:$this->remotePort",
                $errno, $errStr, 0, STREAM_CLIENT_ASYNC_CONNECT, $context);
        }
        return stream_socket_client("tcp://$this->remoteHost:$this->remotePort",
            $errno, $errStr, 0, STREAM_CLIENT_ASYNC_CONNECT);
    }

    /**
     * Try to emit onError callback.
     *
     * @param int $code
     * @param mixed $msg
     * @return void
     */
    protected function emitError(int $code, mixed $msg): void
    {
        $this->status = self::STATUS_CLOSING;
        if ($this->onError) {
            try {
                ($this->onError)($this, $code, $msg);
            } catch (Throwable $e) {
                $this->error($e);
            }
        }
    }

    /**
     * CancelReconnect.
     */
    public function cancelReconnect(): void
    {
        if ($this->reconnectTimer) {
            Timer::del($this->reconnectTimer);
            $this->reconnectTimer = 0;
        }
    }

    /**
     * Get remote address.
     *
     * @return string
     */
    public function getRemoteHost(): string
    {
        return $this->remoteHost;
    }

    /**
     * Get remote URI.
     *
     * @return string
     */
    public function getRemoteURI(): string
    {
        return $this->remoteURI;
    }

    /**
     * Check connection is successfully established or failed.
     *
     * @return void
     */
    public function checkConnection(): void
    {
        // Remove EV_EXPECT for windows.
        if (DIRECTORY_SEPARATOR === '\\' && method_exists($this->eventLoop, 'offExcept')) {
            $this->eventLoop->offExcept($this->socket);
        }
        // Remove write listener.
        $this->eventLoop->offWritable($this->socket);

        if ($this->status !== self::STATUS_CONNECTING) {
            return;
        }

        // Check socket state.
        if ($address = stream_socket_get_name($this->socket, true)) {
            if ($this->proxySocks5 || $this->proxyHttp) {
                $this->startProxyHandshake($address);
                return;
            }
            $this->finishConnect($address);
        } else {
            // Connection failed.
            $this->emitError(static::CONNECT_FAIL, 'connect ' . $this->remoteAddress . ' fail after ' . round(microtime(true) - $this->connectStartTime, 4) . ' seconds');
            if ($this->status === self::STATUS_CLOSING) {
                $this->destroy();
            }
            if ($this->status === self::STATUS_CLOSED) {
                $this->onConnect = null;
            }
        }
    }

    /**
     * Finish connection setup once the socket reaches the remote host, directly or through a proxy.
     *
     * @param string $address
     * @return void
     */
    private function finishConnect(string $address): void
    {
        if (!is_resource($this->socket)) {
            $this->emitError(static::CONNECT_FAIL, 'connect ' . $this->remoteAddress . ' fail after ' . round(microtime(true) - $this->connectStartTime, 4) . ' seconds');
            if ($this->status === self::STATUS_CLOSING) {
                $this->destroy();
            }
            if ($this->status === self::STATUS_CLOSED) {
                $this->onConnect = null;
            }
            return;
        }
        // Nonblocking.
        stream_set_blocking($this->socket, false);
        stream_set_read_buffer($this->socket, 0);
        // Try to open keepalive for tcp and disable Nagle algorithm.
        if (function_exists('socket_import_stream') && $this->transport === 'tcp') {
            $socket = socket_import_stream($this->socket);
            socket_set_option($socket, SOL_SOCKET, SO_KEEPALIVE, 1);
            socket_set_option($socket, SOL_TCP, TCP_NODELAY, 1);
            if (defined('TCP_KEEPIDLE') && defined('TCP_KEEPINTVL') && defined('TCP_KEEPCNT')) {
                socket_set_option($socket, SOL_TCP, TCP_KEEPIDLE, static::TCP_KEEPALIVE_INTERVAL);
                socket_set_option($socket, SOL_TCP, TCP_KEEPINTVL, static::TCP_KEEPALIVE_INTERVAL);
                socket_set_option($socket, SOL_TCP, TCP_KEEPCNT, 1);
            }
        }
        // SSL handshake.
        if ($this->transport === 'ssl') {
            $this->sslHandshakeCompleted = $this->doSslHandshake($this->socket);
            if ($this->sslHandshakeCompleted === 0) {
                // Keep the connection in CONNECTING until TLS is actually established. Retrying
                // through checkConnection() would repeat proxy negotiation, while also watching a
                // connected socket for writes would keep level-triggered loops permanently awake.
                $this->eventLoop->onReadable(
                    $this->socket,
                    fn ($socket) => $this->checkSslHandshake($socket, $address)
                );
                return;
            }
            if ($this->sslHandshakeCompleted === false) {
                return;
            }
        }
        $this->markEstablished($address);
    }

    /**
     * Start negotiating with the proxy. The replies are read from the event loop: a blocking read would
     * stall every other connection of this process for as long as the proxy takes to answer.
     *
     * @param string $address
     * @return void
     */
    private function startProxyHandshake(string $address): void
    {
        // Unbuffered, so that a reply can be read exactly: whatever follows it belongs to the tunnel.
        stream_set_blocking($this->socket, false);
        stream_set_read_buffer($this->socket, 0);
        $this->proxyBuffer = '';
        if ($this->proxySocks5) {
            // SOCKS5 carries each of these behind a one-byte length.
            if (strlen($this->remoteHost) > 255 || strlen($this->proxySocks5Username) > 255 || strlen($this->proxySocks5Password) > 255) {
                $this->proxyFailed('SOCKS5 host, username and password are limited to 255 bytes each');
                return;
            }
            $this->proxyStep = 'method';
            fwrite($this->socket, $this->proxySocks5Username !== '' || $this->proxySocks5Password !== '' ? "\x05\x02\x00\x02" : "\x05\x01\x00");
        } else {
            $this->proxyStep = 'http';
            $str = "CONNECT $this->remoteHost:$this->remotePort HTTP/1.1\r\n";
            $str .= "Host: $this->remoteHost:$this->remotePort\r\n";
            if ($this->proxyAuthorization !== '') {
                $str .= "Proxy-Authorization: $this->proxyAuthorization\r\n";
            }
            $str .= "Proxy-Connection: keep-alive\r\n\r\n";
            fwrite($this->socket, $str);
        }
        // The blocking reads this replaces gave up after default_socket_timeout.
        $timeout = max(1, (int)ini_get('default_socket_timeout'));
        $this->proxyTimer = $this->eventLoop->delay($timeout, function () use ($timeout): void {
            $this->proxyTimer = 0;
            if ($this->status === self::STATUS_CONNECTING && $this->proxyStep !== '') {
                $this->proxyFailed("proxy did not answer within $timeout seconds");
            }
        });
        $this->eventLoop->onReadable($this->socket, fn () => $this->readProxyReply($address));
    }

    /**
     * Read and check the next part of the proxy's reply. Every reply is checked: a refusal that goes
     * unnoticed would leave the connection marked as established, with the application's data sent to
     * the proxy instead of the remote host.
     *
     * @param string $address
     * @return void
     */
    private function readProxyReply(string $address): void
    {
        if ($this->status !== self::STATUS_CONNECTING || $this->proxyStep === '') {
            return;
        }
        if ($this->proxyStep === 'http') {
            // The header block has no announced length, so look before reading and take it and nothing more.
            $peek = (string)@stream_socket_recvfrom($this->socket, 8192, STREAM_PEEK);
            $end = strpos($this->proxyBuffer . $peek, "\r\n\r\n");
            $take = $end === false ? strlen($peek) : $end + 4 - strlen($this->proxyBuffer);
        } else {
            $take = $this->socks5ReplyLength() - strlen($this->proxyBuffer);
        }
        $chunk = $take > 0 ? (string)@fread($this->socket, $take) : '';
        if ($chunk === '') {
            if (!is_resource($this->socket) || feof($this->socket)) {
                $this->proxyFailed('proxy closed the connection');
            }
            return;
        }
        $this->proxyBuffer .= $chunk;
        $reply = $this->proxyBuffer;

        switch ($this->proxyStep) {
            case 'http':
                if (!str_contains($reply, "\r\n\r\n")) {
                    if (strlen($reply) > 16384) {
                        $this->proxyFailed('Proxy CONNECT failed: response headers too large');
                    }
                    return;
                }
                if (!preg_match('/^HTTP\/\d\.\d\s+(\d{3})(?:\s+([^\r\n]+))?/i', $reply, $match)) {
                    $this->proxyFailed('Proxy CONNECT failed: invalid response');
                    return;
                }
                if ((int)$match[1] !== 200) {
                    $reason = $match[2] ?? 'Proxy CONNECT failed';
                    $this->proxyFailed("Proxy CONNECT failed: {$match[1]} $reason");
                    return;
                }
                break;
            case 'method':
                if (strlen($reply) < 2) {
                    return;
                }
                // "\x05\x00" selects no authentication, "\x05\x02" username/password (RFC 1928).
                $withAuth = $this->proxySocks5Username !== '' || $this->proxySocks5Password !== '';
                if ($reply === "\x05\x02" && $withAuth) {
                    $user = $this->proxySocks5Username;
                    $pass = $this->proxySocks5Password;
                    $this->proxyStep = 'auth';
                    $this->proxyBuffer = '';
                    fwrite($this->socket, chr(1) . chr(strlen($user)) . $user . chr(strlen($pass)) . $pass);
                    return;
                }
                if ($reply !== "\x05\x00") {
                    $this->proxyFailed('SOCKS5 authentication method negotiation failed');
                    return;
                }
                $this->sendSocks5Connect();
                return;
            case 'auth':
                if (strlen($reply) < 2) {
                    return;
                }
                if ($reply[1] !== "\x00") {
                    $this->proxyFailed('SOCKS5 authentication failed');
                    return;
                }
                $this->sendSocks5Connect();
                return;
            case 'connect':
                if (isset($reply[1]) && ($reply[0] !== "\x05" || $reply[1] !== "\x00")) {
                    $this->proxyFailed('SOCKS5 connect failed' . ($reply[0] === "\x05" ? ': reply code ' . ord($reply[1]) : ''));
                    return;
                }
                if (strlen($reply) < $this->socks5ReplyLength()) {
                    return;
                }
                break;
        }

        $this->endProxyHandshake();
        $this->finishConnect($address);
    }

    /**
     * Ask the SOCKS5 proxy to connect to the remote host.
     *
     * @return void
     */
    private function sendSocks5Connect(): void
    {
        $this->proxyStep = 'connect';
        $this->proxyBuffer = '';
        fwrite($this->socket, chr(5) . chr(1) . chr(0) . chr(3) . chr(strlen($this->remoteHost)) . $this->remoteHost . pack("n", $this->remotePort));
    }

    /**
     * Length of the SOCKS5 reply being read, as far as the bytes received so far tell.
     *
     * @return int
     */
    private function socks5ReplyLength(): int
    {
        if ($this->proxyStep !== 'connect') {
            return 2;
        }
        // VER REP RSV ATYP BND.ADDR BND.PORT, the address being 4 bytes, 16 bytes or length-prefixed.
        return match ($this->proxyBuffer[3] ?? '') {
            "\x01" => 10,
            "\x04" => 22,
            "\x03" => isset($this->proxyBuffer[4]) ? 7 + ord($this->proxyBuffer[4]) : 5,
            default => 4,
        };
    }

    /**
     * Stop watching for proxy replies.
     *
     * @return void
     */
    private function endProxyHandshake(): void
    {
        $this->proxyStep = $this->proxyBuffer = '';
        if ($this->proxyTimer) {
            $this->eventLoop->offDelay($this->proxyTimer);
            $this->proxyTimer = 0;
        }
        if (is_resource($this->socket)) {
            $this->eventLoop->offReadable($this->socket);
        }
    }

    /**
     * Report a failed proxy negotiation and tear the connection down.
     *
     * @param string $message
     * @return void
     */
    private function proxyFailed(string $message): void
    {
        $this->endProxyHandshake();
        $this->emitError(static::CONNECT_FAIL, $message);
        if ($this->status === self::STATUS_CLOSING) {
            $this->destroy();
        }
        if ($this->status === self::STATUS_CLOSED) {
            $this->onConnect = null;
        }
    }

    /**
     * Continue an asynchronous SSL handshake after the peer supplied more data.
     *
     * @param resource $socket
     * @param string $address
     * @return void
     */
    private function checkSslHandshake($socket, string $address): void
    {
        if ($this->status !== self::STATUS_CONNECTING) {
            return;
        }

        $this->sslHandshakeCompleted = $this->doSslHandshake($socket);
        if ($this->sslHandshakeCompleted !== true) {
            return;
        }

        $this->markEstablished($address);
    }

    /**
     * Finish connection setup after TCP and, when applicable, SSL are established.
     *
     * @param string $address
     * @return void
     */
    private function markEstablished(string $address): void
    {
        // Register a listener waiting read event.
        $this->eventLoop->onReadable($this->socket, $this->baseRead(...));

        $this->status = self::STATUS_ESTABLISHED;
        $this->remoteAddress = $address;

        // Flush data queued before the connection (and SSL handshake) completed.
        if ($this->sendBuffer) {
            $this->eventLoop->onWritable($this->socket, $this->baseWrite(...));
        }

        // Try to emit onConnect callback.
        if ($this->onConnect) {
            try {
                ($this->onConnect)($this);
            } catch (Throwable $e) {
                $this->error($e);
            }
        }
        // Try to emit protocol::onConnect
        if ($this->protocol && method_exists($this->protocol, 'onConnect')) {
            try {
                $this->protocol::onConnect($this);
            } catch (Throwable $e) {
                $this->error($e);
            }
        }
    }
}
