<?php
// Only this file goes in the web root. Fail closed even on older hosting plans.
ini_set('display_errors', '0');
header('Content-Type: application/json; charset=utf-8');
header('Cache-Control: private, no-store');
header('X-Content-Type-Options: nosniff');
header('X-Robots-Tag: noindex');
header("Content-Security-Policy: default-src 'none'; frame-ancestors 'none'");
if (!isset($_SERVER['REQUEST_METHOD']) || $_SERVER['REQUEST_METHOD'] !== 'POST') {
    http_response_code(403);
    exit('{"ok":false,"error":"expired"}');
}
$root=realpath($_SERVER['DOCUMENT_ROOT']);
$file=dirname(__DIR__).'/../cybermed-service.php';
if (PHP_VERSION_ID < 80100 || !$root || $root!==dirname(__DIR__) ||
    !is_file($file) || is_link($file) || realpath($file)!==dirname($root).'/cybermed-service.php') {
    http_response_code(503);
    exit('{"ok":false,"error":"unavailable"}');
}
define('CYBERMED_SITE_ROOT',$root);
require $file;
