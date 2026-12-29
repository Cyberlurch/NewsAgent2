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
// Bind each ciphertext to its row and use an independent key for lookups.
// SQLite never receives the cleartext profile, pending request or address.
final class Registry extends PDO {
    private readonly string $encryptionKey;
    private readonly string $lookupKey;
    public function __construct(string $file,string $master) {
        $this->encryptionKey=hash_hkdf('sha256',$master,32,'cybermed/profiles/v1');
        $this->lookupKey=hash_hkdf('sha256',$master,32,'cybermed/index/v1');
        parent::__construct('sqlite:'.$file,null,null,[PDO::ATTR_ERRMODE=>PDO::ERRMODE_EXCEPTION]);
    }
    public function lookup(string $context): string {
        return hash_hmac('sha256',$context,$this->lookupKey);
    }
    public function seal(array $data,string $context): string {
        $iv=random_bytes(12);
        $cipher=openssl_encrypt(json_encode($data,JSON_THROW_ON_ERROR),'aes-256-gcm',
            $this->encryptionKey,OPENSSL_RAW_DATA,$iv,$tag,$context,16);
        ensure($cipher!==false && strlen($tag)===16,'unavailable');
        return base64_encode($iv.$tag.$cipher);
    }
    public function unseal(string $encoded,string $context): array {
        $blob=base64_decode($encoded,true);
        ensure($blob!==false && strlen($blob)>28,'unavailable');
        $plain=openssl_decrypt(substr($blob,28),'aes-256-gcm',$this->encryptionKey,OPENSSL_RAW_DATA,
            substr($blob,0,12),substr($blob,12,16),$context);
        ensure($plain!==false,'unavailable');
        return json_decode($plain,true,16,JSON_THROW_ON_ERROR);
    }
}
function privateDirectory(string $path,bool $initialize): void {
    if (!is_dir($path)) ensure($initialize && mkdir($path,0700),'unavailable');
    ensure(!is_link($path) && (fileperms($path)&0077)===0,'unavailable');
    $guard=$path.'/.htaccess';
    ensure(!is_link($guard),'unavailable');
    if (!is_file($guard)) ensure(file_put_contents($guard,"Require all denied\n",LOCK_EX)!==false,'unavailable');
}
function database(string $directory,bool $initialize=false): Registry {
    umask(0077);
    ensure(function_exists('openssl_encrypt') && in_array('aes-256-gcm',openssl_get_cipher_methods(),true),'unavailable');
    $keys=$directory.'-keys';
    $file=$directory.'/profiles.sqlite';
    $keyFile=$keys.'/subscriptions.key';
    $new=!file_exists($file);
    ensure((!$new || $initialize) && !is_link($file) && !is_link($keyFile),'unavailable');
    privateDirectory($directory,$new);
    privateDirectory($keys,$new);
    // Initial setup is allowed only on an authenticated check or import.
    // Never regenerate the master key for an existing database.
    if (!is_file($keyFile)) {
        ensure($new,'unavailable');
        $stream=fopen($keyFile,'xb');
        ensure($stream!==false,'unavailable');
        try { ensure(fwrite($stream,random_bytes(32))===32,'unavailable'); }
        finally { fclose($stream); }
    }
    ensure((fileperms($keyFile)&0077)===0,'unavailable');
    $key=file_get_contents($keyFile);
    ensure(is_string($key) && strlen($key)===32,'unavailable');
    $db=new Registry($file,$key);
    $db->exec('PRAGMA busy_timeout=5000; PRAGMA secure_delete=ON; PRAGMA temp_store=MEMORY;');
    $check=$db->lookup('cybermed/storage/v1');
    if ($new) {
        $db->beginTransaction();
        $db->exec('CREATE TABLE profiles(mail_id TEXT PRIMARY KEY, preferences TEXT, revision TEXT, changed INTEGER, source TEXT);
            CREATE TABLE tickets(id TEXT PRIMARY KEY, purpose TEXT, mail_id TEXT, payload TEXT, expires INTEGER);
            CREATE TABLE throttle(id TEXT PRIMARY KEY, count INTEGER, expires INTEGER);
            CREATE TABLE settings(id TEXT PRIMARY KEY, value TEXT);');
        query($db,"INSERT INTO settings VALUES ('key_check',?)",[$check]);
        $db->commit();
    }
    ensure(hash_equals($check,(string)query($db,"SELECT value FROM settings WHERE id='key_check'")->fetchColumn()),'unavailable');
    return $db;
}
function throttle(Registry $db,string $scope,int $limit,int $window): void {
    $id=$db->lookup('throttle:'.$scope);
    query($db,'INSERT INTO throttle VALUES (?,1,?) ON CONFLICT(id) DO UPDATE SET count=count+1',[$id,time()+$window]);
    ensure((int)query($db,'SELECT count FROM throttle WHERE id=?',[$id])->fetchColumn()<=$limit,'rate');
}
function ticket(Registry $db,string $purpose,string $email,int $ttl,array $payload=[]): string {
    $token=bin2hex(random_bytes(32));
    $id=hash('sha256',$token);
    $mailId=$db->lookup('email:'.$email);
    $expires=time()+$ttl;
    $sealed=$db->seal(compact('email','payload'),"ticket:$id:$purpose:$mailId:$expires");
    query($db,'INSERT INTO tickets VALUES (?,?,?,?,?)',[$id,$purpose,$mailId,$sealed,$expires]);
    return $token;
}
function resolve(Registry $db,mixed $token,string $purpose): array {
    ensure(is_string($token) && preg_match('/\A[a-f0-9]{64}\z/',$token)===1,'expired');
    $id=hash('sha256',$token);
    $row=query($db,'SELECT * FROM tickets WHERE id=? AND purpose=? AND expires>?',
        [$id,$purpose,time()])->fetch(PDO::FETCH_ASSOC);
    ensure((bool)$row,'expired');
    return ['id'=>$id]+$db->unseal($row['payload'],"ticket:$id:$purpose:{$row['mail_id']}:{$row['expires']}");
}
function decodedProfile(Registry $db,array $row): array {
    return $db->unseal($row['preferences'],"profile:{$row['mail_id']}:{$row['revision']}")+['revision'=>$row['revision']];
}
function currentProfile(Registry $db,string $email): ?array {
    $row=query($db,'SELECT * FROM profiles WHERE mail_id=?',[$db->lookup('email:'.$email)])->fetch(PDO::FETCH_ASSOC);
    return $row ? decodedProfile($db,$row) : null;
}
function updateProfile(Registry $db,string $email,mixed $revision,?array $new,string $source): void {
    $old=currentProfile($db,$email);
    ensure(($old['revision']??'')===$revision && ($new || $old),'conflict');
    $mailId=$db->lookup('email:'.$email);
    if ($new) {
        if (!$old) ensure((int)query($db,'SELECT count(*) FROM profiles')->fetchColumn()<500,'unavailable');
        $revision=bin2hex(random_bytes(16));
        $sealed=$db->seal($new,"profile:$mailId:$revision");
        query($db,'INSERT OR REPLACE INTO profiles VALUES (?,?,?,?,?)',[$mailId,$sealed,$revision,time(),$source]);
    } else {
        query($db,'DELETE FROM profiles WHERE mail_id=?',[$mailId]);
    }
    query($db,"DELETE FROM tickets WHERE mail_id=? AND purpose IN ('manage','confirm')",[$mailId]);
    // Allow an immediate change of mind. Keep all hourly mail and IP limits.
    if (!$new || $source==='confirmed') {
        query($db,'DELETE FROM throttle WHERE id=?',[$db->lookup('throttle:delay:mail:'.$email)]);
    }
}
// A stop link grants no access to the profile or its mailbox. Changing any
// preference or rejoining creates a fresh revision and revokes older links.
function stopToken(Registry $db,string $mailId,string $revision): string {
    return $db->lookup("cybermed/unsubscribe/v1:$mailId:$revision");
}
function unsubscribe(Registry $db,mixed $token): void {
    ensure(is_string($token) && preg_match('/\A[a-f0-9]{64}\z/',$token)===1,'expired');
    // At most 500 entries. No extra token table, cleartext identifier or
    // per-issue writes. Only decrypt the matching profile, under the write lock.
    $match=null;
    foreach ($db->query('SELECT * FROM profiles') as $row) {
        if (hash_equals(stopToken($db,$row['mail_id'],$row['revision']),$token)) $match=$row;
    }
    ensure($match!==null,'expired');
    $profile=decodedProfile($db,$match);
    updateProfile($db,$profile['email'],$match['revision'],null,'self');
}
function sendLink(string $email,string $purpose,string $token,array $settings): bool {
    $title=match($purpose) {
        'admin'=>'Logga in i Cybermed',
        'manage'=>'Hantera din prenumeration',
        'avsluta'=>'Avsluta din prenumeration',
        'confirm'=>'Bekräfta din prenumeration',
    };
    $message="Cybermed · Democrit AB\n\n".$title."\n\n";
    if ($purpose==='confirm') {
        if ($settings['full']) $message.="Hela Cybermed · ".implode(', ',array_map(fn($v)=>CADENCES[$v],$settings['full']))."\n";
        if ($settings['areas']) $message.="Ämnesbrev · ".CADENCES[$settings['cadence']]."\n".implode(', ',array_map(fn($v)=>AREAS[$v],$settings['areas']))."\n";
        $message.="\nÖppna länken och bekräfta ditt val. Länken gäller i 24 timmar.\n";
    } elseif ($purpose==='avsluta') {
        $message.="Öppna din personliga länk och välj ”Ja, avsluta” för att stoppa alla utskick från Cybermed.\n";
        $message.="Du kan när som helst prenumerera igen.\n";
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
function dispatch(Registry $db,array $data,string $ip,?string $cookie,callable $mail,callable $session): array {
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
        $withStop=($data['with_unsubscribe']??false)===true;
        $recipients=$emails=$unsubscribe=[];
        foreach ($db->query('SELECT * FROM profiles') as $row) {
            $p=decodedProfile($db,$row);
            unset($p['revision']);
            if ($cadence==='topics' && $p['areas']) {
                unset($p['full']);
                $recipients[]=$p+['confirmed'=>true,'enabled'=>true];
            } elseif ($p['full'] && ($cadence==='yearly' || in_array($cadence,$p['full'],true))) {
                $emails[]=$p['email'];
            } else {
                continue;
            }
            if ($withStop) $unsubscribe[]=stopToken($db,$row['mail_id'],$row['revision']);
        }
        $result=$cadence==='topics' ? compact('recipients') : compact('emails');
        if ($withStop) $result['unsubscribe']=$unsubscribe;
        return $result;
    }
    if ($action==='unsubscribe') {
        unsubscribe($db,$data['token']??null);
        return [];
    }
    if (in_array($action,['admin_request','request','manage','request_stop'],true)) {
        $admin=$action==='admin_request';
        $email=$admin ? EDITOR : address($data['email']??null);
        $prefs=$action==='request'?profile($data,$email):[];
        throttle($db,'ip:'.$ip,25,3600);
        throttle($db,($admin?'admin:':'mail:').$email,5,3600);
        throttle($db,'delay:'.($admin?'admin:':'mail:').$email,1,45);
        throttle($db,'site',200,3600);
        $existing=currentProfile($db,$email);
        if ($action==='request_stop') {
            if ($existing) {
                $token=stopToken($db,$db->lookup('email:'.$email),$existing['revision']);
                ensure($mail($email,'avsluta',$token,[]),'unavailable');
            }
            return [];
        }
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
            foreach ($db->query('SELECT * FROM profiles') as $row) {
                $profiles[]=decodedProfile($db,$row);
            }
            usort($profiles,fn($a,$b)=>strcmp($a['email'],$b['email']));
            return compact('profiles');
        }
        ensure(in_array($action,['admin_save','admin_stop'],true));
        $email=address($data['email']??null);
        updateProfile($db,$email,$data['revision']??null,$action==='admin_stop'?null:profile($data,$email),'admin');
        return [];
    }
    if ($action==='confirm') {
        $auth=resolve($db,$data['token']??null,'confirm');
        updateProfile($db,$auth['email'],'',$auth['payload'],'confirmed');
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
function executeRequest(Registry $db,array $data,string $ip,?string $cookie,callable $mail,callable $session): array {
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
if (!defined('CYBERMED_SITE_ROOT')) { http_response_code(403); exit; }
try {
    $max=isset($_SERVER['HTTP_X_CYBERMED_KEY'])?524288:4096;
    $raw=file_get_contents('php://input',false,null,0,$max+1);
    ensure(is_string($raw) && strlen($raw)<=$max);
    $input=json_decode($raw,true,12);
    ensure(is_array($input) && is_string($input['action']??null));
    serviceAuth($input['action'],$_SERVER);
    // Never create a database below this site's document root.
    $root=realpath($_SERVER['DOCUMENT_ROOT']??'');
    ensure($root!==false && $root===CYBERMED_SITE_ROOT && dirname($root)===__DIR__,'unavailable');
    $db=database(dirname($root).'/cybermed-private',in_array($input['action'],['check','import'],true));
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
