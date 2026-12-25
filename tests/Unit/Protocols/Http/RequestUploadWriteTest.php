<?php

use Workerman\Protocols\Http\Request;

it('stores uploaded files byte for byte, alongside post fields', function (int $size) {
    $content = $size > 0 ? substr(str_repeat('0123456789abcdefghijklmnopqrstuvwxyz', intdiv($size, 36) + 1), 0, $size) : '';
    $boundary = 'XBOUNDARYX';
    $body = "--$boundary\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\nhello world\r\n"
        . "--$boundary\r\nContent-Disposition: form-data; name=\"f\"; filename=\"a.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n$content\r\n"
        . "--$boundary\r\nContent-Disposition: form-data; name=\"after\"\r\n\r\nlast\r\n"
        . "--$boundary--\r\n";
    $request = new Request("POST / HTTP/1.1\r\nHost: a\r\nContent-Type: multipart/form-data; boundary=$boundary\r\nContent-Length: " . strlen($body) . "\r\n\r\n$body");

    $file = $request->file('f');
    expect($file['error'])->toBe(UPLOAD_ERR_OK)
        ->and($file['size'])->toBe($size)
        ->and(filesize($file['tmp_name']))->toBe($size)
        ->and(file_get_contents($file['tmp_name']) === $content)->toBeTrue()
        ->and($request->post())->toBe(['title' => 'hello world', 'after' => 'last']);
})->with([0, 1, 1048575, 1048576, 1048577, 3 * 1048576 + 5]);
