//! Active-active relays for the dedicated ATK1 stream. The host performs
//! mutual authentication and binds an application session to one scope.
//! The only retry authority here is a replicated, serialized delivery ID.
use atto_registry::keyed::{ActorId,Scope};
pub use wire_key::keyed::{Call,Op,Reply,Status};
use std::io::{self,Read,Write};

fn invalid()->io::Error {io::ErrorKind::InvalidData.into()}

fn check(c:&Call,scope:Scope<'_>,groups:u8)->io::Result<()> {
    if !matches!(c.op,Op::Deliver|Op::Locate) || !(2..=4).contains(&groups) ||
        c.group>=groups || ActorId::parse(&c.key,scope).is_none() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    c.write(io::sink())
}

fn valid_reply(c:&Call,r:&Reply)->bool {
    use Status::*;
    match (c.op,r.status) {
        (Op::Deliver,Processed)=>r.term==c.term && r.generation==c.generation && r.sequence==c.sequence,
        (Op::Locate,Active|Frozen)=>r.term>0 && r.generation>0,
        (Op::Locate,Absent)=>r.term>0 && r.generation==0,
        (_,Stale|Busy|Rejected)=>true,
        _=>false,
    }
}

/// Handle one request on an authenticated downstream stream. The callback
/// must use an authenticated route and validate the entire receipt echo.
/// Close the session on any error, including missing upstream receipts.
pub fn relay<S:Read+Write>(down:&mut S,scope:Scope<'_>,groups:u8,
    now:impl FnOnce()->u64, forward:impl FnOnce(&Call)->io::Result<Reply>)->io::Result<()> {
    let c=Call::read(&mut *down)?;
    check(&c,scope,groups)?;
    if now()>=c.deadline_ms {return Err(io::ErrorKind::TimedOut.into());}
    let reply=forward(&c)?;
    if !valid_reply(&c,&reply) {return Err(invalid());}
    reply.write(&c,down)
}

/// A transport failure after dispatch can leave an applied delivery.
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Failure { Invalid, Unavailable, Uncertain }

pub struct Pair<S> {
    slots:[Option<S>;2],
    next:usize,
}

impl<S:Read+Write> Pair<S> {
    pub fn new(a:S,b:S)->Self {Self{slots:[Some(a),Some(b)], next:0}}
    pub fn install(&mut self,slot:usize,stream:S)->io::Result<()> {
        let p=self.slots.get_mut(slot).ok_or_else(invalid)?;
        *p=Some(stream);
        Ok(())
    }

    /// Alternate first attempts. Retry a transport failure once on the
    /// other broker with the exact same packet, including its deadline.
    /// The application must serialize requests for each actor and may
    /// retry only under the same sequence after an ambiguous result.
    pub fn call(&mut self,c:&Call,scope:Scope<'_>,groups:u8,now:impl Fn()->u64)
        ->Result<Reply,Failure> {
        check(c,scope,groups).map_err(|_|Failure::Invalid)?;
        let mut packet=Vec::new();
        c.write(&mut packet).map_err(|_|Failure::Invalid)?;
        let first=self.next;
        self.next^=1;
        let mut attempted=false;
        for slot in [first,first^1] {
            if now()>=c.deadline_ms {break;}
            let Some(mut s)=self.slots[slot].take() else {continue};
            let retry=attempted;
            attempted=true;
            if s.write_all(&packet).and_then(|_|s.flush()).is_err() {continue;}
            let Ok(reply)=Reply::read(c,&mut s) else {continue;};
            if !valid_reply(c,&reply) {continue;}
            self.slots[slot]=Some(s);
            if retry && c.op==Op::Deliver && reply.status!=Status::Processed {
                // A later refusal cannot certify that the first attempt failed.
                return Err(Failure::Uncertain);
            }
            return Ok(reply);
        }
        Err(if attempted && c.op==Op::Deliver {Failure::Uncertain} else {Failure::Unavailable})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    #[derive(Default)]
    struct Io(Cursor<Vec<u8>>,Vec<u8>);
    impl Read for Io { fn read(&mut self,b:&mut[u8])->io::Result<usize>{self.0.read(b)} }
    impl Write for Io {
        fn write(&mut self,b:&[u8])->io::Result<usize>{self.1.write(b)}
        fn flush(&mut self)->io::Result<()>{Ok(())}
    }
    fn scope()->Scope<'static> {Scope{tenant:"t",namespace:"n",actor_type:"f"}}
    fn request()->Call {
        Call{op:Op::Deliver,group:0,other:0,term:7,generation:2,sequence:9,value:11,state:0,
             deadline_ms:100,key:b"OAID\x01\0\x01t\0\x01n\0\x01f\x01\0\x01x".to_vec()}
    }
    fn response()->Reply {Reply{status:Status::Processed,term:7,generation:2,sequence:9,state:31}}
    #[test]
    fn partition_lost_reply_forwards_identical_bytes_or_returns_uncertain() {
        let c=request();
        let mut up=Io::default();
        response().write(&c,up.0.get_mut()).unwrap();
        let mut pair=Pair::new(Io::default(),up);
        assert_eq!(pair.call(&c,scope(),3,||99),Ok(response()));
        assert!(pair.slots[0].is_none());
        assert_eq!(Call::decode(&pair.slots[1].as_ref().unwrap().1).unwrap(),c);
        pair.install(0,Io::default()).unwrap();
        assert_eq!(pair.call(&c,scope(),3,||99),Err(Failure::Uncertain));
        assert_eq!(pair.call(&c,scope(),3,||99),Err(Failure::Unavailable));
    }
    #[test]
    fn partition_stale_second_broker_cannot_disprove_prior_delivery() {
        let c=request();
        let mut stale=Io::default();
        Reply{status:Status::Stale,..response()}.write(&c,stale.0.get_mut()).unwrap();
        let mut pair=Pair::new(Io::default(),stale);
        assert_eq!(pair.call(&c,scope(),3,||99),Err(Failure::Uncertain));
    }
    #[test]
    fn canonical_relay_denies_operator_expiry_wrong_scope_and_mismatched_reply() {
        let c=request();
        let mut other=c.clone();other.key[7]=b'u';
        let admin=Call{op:Op::Freeze,sequence:0,value:0,other:1,..c.clone()};
        for (packet,time) in [(other,99),(admin,99),(c.clone(),100)] {
            let mut down=Io::default();
            packet.write(down.0.get_mut()).unwrap();
            assert!(relay(&mut down,scope(),3,||time,|_|panic!()).is_err());
            assert!(down.1.is_empty());
        }
        let mut down=Io::default();
        c.write(down.0.get_mut()).unwrap();
        assert!(relay(&mut down,scope(),3,||99,|_|Ok(Reply{sequence:8,..response()})).is_err());
        assert!(down.1.is_empty());
    }
}
