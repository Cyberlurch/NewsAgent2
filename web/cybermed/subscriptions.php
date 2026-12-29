<?php
declare(strict_types=1);
// Only the deployment build supplies these SHA-256 digests. Never embed a bearer key.
const READ_HASH = '__READ_HASH__';
const IMPORT_HASH = '__IMPORT_HASH__';
const EDITOR = '__EDITOR__';
const BASE = 'https://democrit.org/cybermed/';
const COOKIE_NAME = '__Host-cybermed';
const CADENCES = ['daily'=>'Vardagar', 'weekly'=>'Varje vecka', 'monthly'=>'Månadsvis'];
const AREAS = [
    'general-icu'=>'Allmän intensivvård', 'cns'=>'CNS och smärta', 'resp'=>'Respiration',
    'circ'=>'Cirkulation', 'renal'=>'Elimination och dialys', 'nutrition'=>'Nutrition',
    'access'=>'Kärlaccess', 'ethics'=>'Etik', 'donation'=>'Donation', 'infection'=>'Infektion och koagulation',
    'general-op'=>'Allmän anestesi', 'nora'=>'NORA', 'surgery'=>'Kirurgi och urologi',
    'obs'=>'Obstetrik och gynekologi', 'ent'=>'ÖNH och tandvård', 'ortho'=>'Ortopedi och regionalanestesi',
    'paeds'=>'Barn', 'transport'=>'Transport och beredskap', 'acute'=>'Akutsjukvård',
    'education'=>'Utbildning', 'research'=>'Forskning', 'documentation'=>'Klinisk dokumentation'
];
final class Rejected extends RuntimeException {}
function ensure(bool $condition, string $reason='invalid'): void {
    if (!$condition) throw new Rejected($reason);
}
function address(mixed $v): string {
    ensure(is_string($v) && strlen($v)<=254 && strlen(explode('@',$v)[0])<=64
        && preg_match('/\A[A-Za-z0-9_+%-]+(?:\.[A-Za-z0-9_+%-]+)*@(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,63}\z/', $v)===1);
    return strtolower($v);
}
function choices(mixed $items, array $allowed): array {
    ensure(is_array($items) && array_is_list($items) && count($items)<=count($allowed));
    $result=[];
    foreach ($items as $item) {
        ensure(is_string($item) && isset($allowed[$item]) && !isset($result[$item]));
        $result[$item]=true;
    }
    return array_keys($result);
}
function profile(array $input, string $email): array {
    $full=choices($input['full']??null,CADENCES);
    $areas=choices($input['areas']??null,AREAS);
    $cadence=$input['cadence']??null;
    ensure(($full || $areas) && is_string($cadence) && isset(CADENCES[$cadence]));
    return compact('email','full','areas','cadence');
}
function query(PDO $db,string $sql,array $args=[]): PDOStatement {
    $q=$db->prepare($sql);
    $q->execute($args);
    return $q;
}
function database(string $directory): PDO {
    umask(0077);
    if (!is_dir($directory)) ensure(mkdir($directory,0700) || is_dir($directory),'unavailable');
    ensure(!is_link($directory),'unavailable');
    $guard=$directory.'/.htaccess';
    if (!is_file($guard)) ensure(file_put_contents($guard,"Require all denied\n",LOCK_EX)!==false,'unavailable');
    $db=new PDO('sqlite:'.$directory.'/profiles.sqlite',null,null,[PDO::ATTR_ERRMODE=>PDO::ERRMODE_EXCEPTION]);
    $db->exec('PRAGMA busy_timeout=5000; PRAGMA secure_delete=ON;
        CREATE TABLE IF NOT EXISTS profiles(email TEXT PRIMARY KEY, preferences TEXT, revision TEXT, changed INTEGER, source TEXT);
        CREATE TABLE IF NOT EXISTS tickets(id TEXT PRIMARY KEY, purpose TEXT, email TEXT, payload TEXT, expires INTEGER);
        CREATE TABLE IF NOT EXISTS throttle(id TEXT PRIMARY KEY, count INTEGER, expires INTEGER);
        CREATE TABLE IF NOT EXISTS settings(id TEXT PRIMARY KEY, value TEXT);');
    query($db,"INSERT OR IGNORE INTO settings VALUES ('salt',?)",[bin2hex(random_bytes(32))]);
    return $db;
}
function throttle(PDO $db,string $scope,int $limit,int $window): void {
    $salt=query($db,"SELECT value FROM settings WHERE id='salt'")->fetchColumn();
    $id=hash_hmac('sha256',$scope,$salt);
    query($db,'INSERT INTO throttle VALUES (?,1,?) ON CONFLICT(id) DO UPDATE SET count=count+1',[$id,time()+$window]);
    ensure((int)query($db,'SELECT count FROM throttle WHERE id=?',[$id])->fetchColumn()<=$limit,'rate');
}
function ticket(PDO $db,string $purpose,string $email,int $ttl,array $payload=[]): string {
    $token=bin2hex(random_bytes(32));
    query($db,'INSERT INTO tickets VALUES (?,?,?,?,?)',
          [hash('sha256',$token),$purpose,$email,json_encode($payload,JSON_THROW_ON_ERROR),time()+$ttl]);
    return $token;
}
function resolve(PDO $db,mixed $token,string $purpose): array {
    ensure(is_string($token) && preg_match('/\A[a-f0-9]{64}\z/',$token)===1,'expired');
    $row=query($db,'SELECT * FROM tickets WHERE id=? AND purpose=? AND expires>?',
        [hash('sha256',$token),$purpose,time()])->fetch(PDO::FETCH_ASSOC);
    ensure((bool)$row,'expired');
    return $row;
}
function currentProfile(PDO $db,string $email): ?array {
    $row=query($db,'SELECT preferences,revision FROM profiles WHERE email=?',[$email])->fetch(PDO::FETCH_ASSOC);
    return $row ? json_decode($row['preferences'],true,16,JSON_THROW_ON_ERROR)+['revision'=>$row['revision']] : null;
}
function updateProfile(PDO $db,string $email,mixed $revision,?array $new,string $source): void {
    $old=currentProfile($db,$email);
    ensure(($old['revision']??'')===$revision && ($new || $old),'conflict');
    if ($new) {
        if (!$old) ensure((int)query($db,'SELECT count(*) FROM profiles')->fetchColumn()<500,'unavailable');
        query($db,'INSERT OR REPLACE INTO profiles VALUES (?,?,?,?,?)',
            [$email,json_encode($new,JSON_THROW_ON_ERROR),bin2hex(random_bytes(16)),time(),$source]);
    } else {
        query($db,'DELETE FROM profiles WHERE email=?',[$email]);
    }
    query($db,"DELETE FROM tickets WHERE email=? AND purpose IN ('manage','confirm')",[$email]);
}
function sendLink(string $email,string $purpose,string $token,array $settings): bool {
    $title=match($purpose) {
        'admin'=>'Logga in i Cybermed',
        'manage'=>'Hantera din prenumeration',
        'confirm'=>'Bekräfta din prenumeration',
    };
    $message="Cybermed · Democrit AB\n\n".$title."\n\n";
    if ($purpose==='confirm') {
        if ($settings['full']) $message.="Hela Cybermed · ".implode(', ',array_map(fn($v)=>CADENCES[$v],$settings['full']))."\n";
        if ($settings['areas']) $message.="Ämnesbrev · ".CADENCES[$settings['cadence']]."\n".implode(', ',array_map(fn($v)=>AREAS[$v],$settings['areas']))."\n";
        $message.="\nÖppna länken och bekräfta ditt val. Länken gäller i 24 timmar.\n";
    } else {
        $message.="Länken är personlig och gäller i 15 minuter.\n";
    }
    $message.=BASE.'#'.$purpose.'/'.$token."\n\nOm du inte har bett om länken kan du ignorera mejlet.\n";
    return mail($email,'=?UTF-8?B?'.base64_encode('Cybermed · '.$title).'?=', $message,
        ['From'=>'Cybermed <'.EDITOR.'>', 'Content-Type'=>'text/plain; charset=UTF-8',
         'Content-Transfer-Encoding'=>'8bit','Auto-Submitted'=>'auto-generated']);
}
function serviceAuth(string $action, array $server): void {
    ensure(in_array($server['HTTP_HOST']??'',['democrit.org','www.democrit.org'],true)
        && ($server['HTTPS']??'')==='on' && ($server['REQUEST_METHOD']??'')==='POST'
        && strtolower(trim(explode(';',$server['CONTENT_TYPE']??'')[0]))==='application/json');
    if (in_array($action,['import','audience','check'],true)) {
        $key=$server['HTTP_X_CYBERMED_KEY']??'';
        ensure(!isset($server['HTTP_ORIGIN']) && preg_match('/\A[a-f0-9]{64}\z/',$key)===1
            && hash_equals($action==='import'?IMPORT_HASH:READ_HASH,hash('sha256',$key)),'expired');
    } else {
        ensure(($server['HTTP_ORIGIN']??'')==='https://'.$server['HTTP_HOST']);
    }
}
function dispatch(PDO $db,array $data,string $ip,?string $cookie,callable $mail,callable $session): array {
    $action=$data['action']??'';
    $ready=(bool)query($db,"SELECT value FROM settings WHERE id='imported'")->fetchColumn();
    if ($action==='check') return ['ready'=>$ready, 'mail'=>function_exists('mail')];
    if ($action==='import') {
        ensure(!$ready,'conflict');
        $rows=$data['profiles']??null;
        ensure(is_array($rows) && array_is_list($rows) && count($rows)>0 && count($rows)<=500);
        $imported=$skipped=0;
        foreach ($rows as $item) {
            ensure(is_array($item));
            $email=address($item['email']??null);
            $new=profile($item,$email);
            if (currentProfile($db,$email)) { $skipped++; continue; }
            updateProfile($db,$email,'',$new,'import');
            $imported++;
        }
        query($db,"INSERT INTO settings VALUES ('imported',?)",[time()]);
        return compact('imported','skipped');
    }
    ensure($ready,'unavailable');
    if ($action==='audience') {
        $cadence=$data['cadence']??'';
        ensure(is_string($cadence) && (isset(CADENCES[$cadence]) || in_array($cadence,['yearly','topics'],true)));
        $recipients=$emails=[];
        foreach ($db->query('SELECT preferences FROM profiles ORDER BY email') as $row) {
            $p=json_decode($row['preferences'],true,16,JSON_THROW_ON_ERROR);
            if ($cadence==='topics' && $p['areas']) {
                unset($p['full']);
                $recipients[]=$p+['confirmed'=>true,'enabled'=>true];
            } elseif ($p['full'] && ($cadence==='yearly' || in_array($cadence,$p['full'],true))) {
                $emails[]=$p['email'];
            }
        }
        return $cadence==='topics' ? compact('recipients') : compact('emails');
    }
    if (in_array($action,['admin_request','request','manage'],true)) {
        $admin=$action==='admin_request';
        $email=$admin ? EDITOR : address($data['email']??null);
        $prefs=$action==='request'?profile($data,$email):[];
        throttle($db,'ip:'.$ip,25,3600);
        throttle($db,($admin?'admin:':'mail:').$email,5,3600);
        throttle($db,'delay:'.($admin?'admin:':'mail:').$email,1,45);
        throttle($db,'site',200,3600);
        $existing=currentProfile($db,$email);
        if ($action==='manage' && !$existing) return [];
        $purpose=$admin?'admin':($existing?'manage':'confirm');
        $payload=$purpose==='confirm'?$prefs:[];
        $token=ticket($db,$purpose,$email,$purpose==='confirm'?86400:900,$payload);
        ensure($mail($email,$purpose,$token,$payload),'unavailable');
        return [];
    }
    if ($action==='admin_login') {
        $auth=resolve($db,$data['token']??null,'admin');
        query($db,"DELETE FROM tickets WHERE purpose='admin'");
        $session(ticket($db,'session',$auth['email'],1800));
        return [];
    }
    if (str_starts_with($action,'admin_')) {
        $auth=resolve($db,$cookie,'session');
        if ($action==='admin_logout') {
            query($db,'DELETE FROM tickets WHERE id=?',[$auth['id']]);
            $session('');
            return [];
        }
        if ($action==='admin_list') {
            $profiles=[];
            foreach ($db->query('SELECT preferences,revision FROM profiles ORDER BY email') as $row) {
                $profiles[]=json_decode($row['preferences'],true,16,JSON_THROW_ON_ERROR)+['revision'=>$row['revision']];
            }
            return compact('profiles');
        }
        ensure(in_array($action,['admin_save','admin_stop'],true));
        $email=address($data['email']??null);
        updateProfile($db,$email,$data['revision']??null,$action==='admin_stop'?null:profile($data,$email),'admin');
        return [];
    }
    if ($action==='confirm') {
        $auth=resolve($db,$data['token']??null,'confirm');
        updateProfile($db,$auth['email'],'',json_decode($auth['payload'],true,16,JSON_THROW_ON_ERROR),'confirmed');
        return [];
    }
    ensure(in_array($action,['open','save','stop'],true));
    $auth=resolve($db,$data['token']??null,'manage');
    $email=$auth['email'];
    $p=currentProfile($db,$email);
    ensure($p!==null,'expired');
    if ($action==='open') {
        $revision=$p['revision'];
        unset($p['revision']);
        return ['profile'=>$p,'revision'=>$revision];
    }
    updateProfile($db,$email,$data['revision']??null,$action==='stop'?null:profile($data,$email),'self');
    return [];
}
function executeRequest(PDO $db,array $data,string $ip,?string $cookie,callable $mail,callable $session): array {
    $db->exec('BEGIN IMMEDIATE');
    try {
        query($db,'DELETE FROM tickets WHERE expires<=?',[time()]);
        query($db,'DELETE FROM throttle WHERE expires<=?',[time()]);
        $response=dispatch($db,$data,$ip,$cookie,$mail,$session);
        $db->exec('COMMIT');
        return ['ok'=>true]+$response;
    } catch (Throwable $e) {
        $db->exec('ROLLBACK');
        throw $e;
    }
}
function adminCookie(string $value): void {
    ensure(setcookie(COOKIE_NAME,$value,['expires'=>$value ? time()+1800 : 1,
        'path'=>'/','secure'=>true,'httponly'=>true,'samesite'=>'Strict']),'unavailable');
}
if (PHP_SAPI==='cli') return;
ini_set('display_errors','0');
header('Content-Type: application/json; charset=utf-8');
header('Cache-Control: private, no-store');
header('X-Content-Type-Options: nosniff');
header('X-Robots-Tag: noindex');
header("Content-Security-Policy: default-src 'none'; frame-ancestors 'none'");
try {
    $max=isset($_SERVER['HTTP_X_CYBERMED_KEY'])?524288:4096;
    $raw=file_get_contents('php://input',false,null,0,$max+1);
    ensure(is_string($raw) && strlen($raw)<=$max);
    $input=json_decode($raw,true,12);
    ensure(is_array($input) && is_string($input['action']??null));
    serviceAuth($input['action'],$_SERVER);
    // Never create a database below this site's document root.
    $root=realpath($_SERVER['DOCUMENT_ROOT']??'');
    ensure($root!==false && $root===dirname(__DIR__),'unavailable');
    $db=database(dirname($root).'/cybermed-private');
    $response=executeRequest($db,$input,$_SERVER['REMOTE_ADDR']??'',$_COOKIE[COOKIE_NAME]??null,'sendLink','adminCookie');
    echo json_encode($response,JSON_THROW_ON_ERROR);
} catch (Rejected $e) {
    $err=$e->getMessage();
    http_response_code(match($err){'expired'=>403,'rate'=>429,'conflict'=>409,'unavailable'=>503,default=>400});
    echo json_encode(['ok'=>false,'error'=>$err]);
} catch (Throwable $e) {
    http_response_code(503);
    echo '{"ok":false,"error":"unavailable"}';
}
