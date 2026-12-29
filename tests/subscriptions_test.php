<?php
declare(strict_types=1);
// No mail or network. Exercise the same storage and authorization code used by the endpoint.
require dirname(__DIR__).'/web/cybermed/subscriptions.php';
function verify(bool $pass): void { if (!$pass) throw new Exception('Failed check'); }
$dir=sys_get_temp_dir().'/cybermed-'.bin2hex(random_bytes(8));
$keyDir=$dir.'-keys';
$keyFile=$keyDir.'/subscriptions.key';
function mustReject(callable $fn): void {
    try { $fn(); throw new Exception('Unexpected success'); }
    catch (Rejected $e) { verify($e->getMessage()==='unavailable'); }
}
function inspectStorage(string $directory,array $forbidden): void {
    foreach (glob($directory.'/profiles.sqlite*') as $file) {
        $raw=file_get_contents($file);
        foreach ($forbidden as $value) verify(!str_contains($raw,$value));
    }
}
mustReject(fn()=>database($dir));
verify(!file_exists($keyFile));
$db=database($dir,true);
verify((fileperms($keyFile)&0777)===0600 && filesize($keyFile)===32);
verify((fileperms($dir)&0777)===0700 && (fileperms($keyDir)&0777)===0700);
verify(!file_exists($dir.'/subscriptions.key'));

$cookie=null;
$outbox=[];
$send=function (...$args) use (&$outbox) { $outbox[]=$args; return true; };
$session=function ($s) use (&$cookie) { $cookie=$s; };
function callApi(string $action, array $data=[],string $expected=''): array {
    global $db,$send,$cookie,$session;
    try {
        $result=executeRequest($db,['action'=>$action]+$data,'127.0.0.1',$cookie,$send,$session);
        verify($expected==='' && $result['ok']);
        return $result;
    } catch (Rejected $e) {
        if (!$expected || $e->getMessage()!==$expected) throw $e;
        return [];
    }
}
try {
    $server=['HTTP_HOST'=>'democrit.org','HTTPS'=>'on','REQUEST_METHOD'=>'POST',
        'CONTENT_TYPE'=>'application/json','HTTP_ORIGIN'=>'https://democrit.org'];
    serviceAuth('manage',$server);
    foreach ([['audience',[]],['import',[]],['open',['HTTP_ORIGIN'=>'https://example.test']],
              ['manage',['REQUEST_METHOD'=>'GET']],['request',['HTTPS'=>'off']]] as [$act,$change]) {
        try { serviceAuth($act,$change+$server); verify(false); } catch (Rejected $e) {}
    }
    $one=['email'=>'A@example.test','full'=>['daily','weekly','monthly'],'areas'=>[],'cadence'=>'weekly'];
    $two=['email'=>'b@example.test','full'=>[],'areas'=>['renal','resp'],'cadence'=>'weekly'];
    callApi('audience',['cadence'=>'weekly'],'unavailable');
    callApi('import',['profiles'=>[$one,['areas'=>['bad']]+$two]],'invalid');
    verify(!currentProfile($db,'a@example.test'));
    verify(callApi('import',['profiles'=>[$one]])['imported']===1 && !$outbox);
    callApi('import',['profiles'=>[$one]],'conflict');
    callApi('admin_list',[],'expired');
    callApi('admin_request');
    $admin=['token'=>end($outbox)[2]];
    callApi('confirm',$admin,'expired');
    callApi('admin_login',$admin);
    callApi('admin_login',$admin,'expired');
    verify(count(callApi('admin_list')['profiles'])===1);
    callApi('request',$two);
    $token=['token'=>end($outbox)[2]];
    callApi('request',$two,'rate');
    $hidden=['@example.test','127.0.0.1','weekly','monthly','renal','resp',$cookie,$token['token'],file_get_contents($keyFile)];
    inspectStorage($dir,$hidden);
    // Inspect an active rollback journal as well as the database.
    $db->exec('BEGIN IMMEDIATE');
    $db->exec("UPDATE tickets SET expires=expires+5 WHERE purpose='confirm'");
    verify(is_file($dir.'/profiles.sqlite-journal'));
    inspectStorage($dir,$hidden);
    mustReject(fn()=>resolve($db,$token['token'],'confirm'));
    $db->exec('ROLLBACK');
    // Ciphertexts cannot be moved between token purposes or records.
    $db->exec('BEGIN IMMEDIATE');
    $db->exec("UPDATE tickets SET purpose='admin' WHERE purpose='confirm'");
    mustReject(fn()=>resolve($db,$token['token'],'admin'));
    $db->exec('ROLLBACK');
    verify(!callApi('audience',['cadence'=>'topics'])['recipients']);
    callApi('admin_login',$token,'expired');
    callApi('confirm',$token);
    callApi('confirm',$token,'expired');
    verify(callApi('audience',['cadence'=>'topics'])['recipients'][0]['areas']===['renal','resp']);
    verify(callApi('audience',['cadence'=>'yearly'])['emails']===['a@example.test']);
    inspectStorage($dir,$hidden);
    $db->exec('BEGIN IMMEDIATE');
    $db->exec("UPDATE profiles SET preferences=(SELECT preferences FROM profiles LIMIT 1)");
    mustReject(fn()=>dispatch($db,['action'=>'audience','cadence'=>'weekly'],'127.0.0.1',null,$send,$session));
    $db->exec('ROLLBACK');
    $db->exec('BEGIN IMMEDIATE');
    $db->exec("UPDATE profiles SET preferences='AAAA'");
    mustReject(fn()=>currentProfile($db,'a@example.test'));
    $db->exec('ROLLBACK');
    // Read through a fresh connection, as the next server request would.
    $db=database($dir);
    $topics=callApi('audience',['cadence'=>'topics'])['recipients'][0];
    verify($topics===['email'=>$two['email'],'areas'=>$two['areas'],'cadence'=>'weekly','confirmed'=>true,'enabled'=>true]);
    callApi('request',['areas'=>['resp']]+$one);
    verify(end($outbox)[1]==='manage');
    $manage=['token'=>end($outbox)[2]];
    $rev=callApi('open',$manage)['revision'];
    callApi('save',$manage+['revision'=>'stale']+$two,'conflict');
    callApi('save',$manage+['revision'=>$rev]+$two);
    callApi('open',$manage,'expired');
    verify(!callApi('audience',['cadence'=>'weekly'])['emails']);
    verify(count(callApi('audience',['cadence'=>'topics'])['recipients'])===2);
    $profiles=callApi('admin_list')['profiles'];
    callApi('admin_stop',$profiles[1]);
    callApi('admin_save',$profiles[1],'conflict');
    callApi('admin_save',['revision'=>'']+$two);
    callApi('admin_save',['revision'=>'']+$two,'conflict');
    callApi('admin_save',['revision'=>$profiles[0]['revision']]+$one);
    callApi('admin_logout');
    callApi('admin_list',[],'expired');
    $db->exec('DELETE FROM throttle');
    callApi('manage',$two);
    $user=['token'=>end($outbox)[2]];
    callApi('stop',$user+['revision'=>callApi('open',$user)['revision']]);
    verify(!currentProfile($db,$two['email']));
    callApi('open',$user,'expired');
    callApi('manage',$one);
    $db->exec('UPDATE tickets SET expires=0');
    callApi('open',['token'=>end($outbox)[2]],'expired');
    verify(callApi('audience',['cadence'=>'monthly'])['emails']===['a@example.test']);
    callApi('request',['email'=>"reader@example.test\nBcc: other@example.test"]+$one,'invalid');
    $db=null;
    $key=file_get_contents($keyFile);
    unlink($keyFile);
    mustReject(fn()=>database($dir,true));
    verify(!file_exists($keyFile));
    file_put_contents($keyFile,random_bytes(32));
    mustReject(fn()=>database($dir));
    file_put_contents($keyFile,$key);
    $db=database($dir);
    verify(callApi('audience',['cadence'=>'yearly'])['emails']===['a@example.test']);
    echo "Subscription checks passed\n";
} finally {
    $db=null;
    foreach (['.htaccess','profiles.sqlite'] as $name) unlink($dir.'/'.$name);
    rmdir($dir);
    foreach (['.htaccess','subscriptions.key'] as $name) if (is_file($keyDir.'/'.$name)) unlink($keyDir.'/'.$name);
    rmdir($keyDir);
}
