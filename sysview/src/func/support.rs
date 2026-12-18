use super::*;

pub(super) fn nullable(arg_li: &[OwnedDatum], index: usize) -> bool {
  arg_li.get(index).is_none_or(OwnedDatum::is_null)
}

/// Splits a possibly quoted `schema.name`, honouring `""` escapes.
///
/// Unquoted parts fold to lower case like PostgreSQL; quoted parts keep their
/// exact spelling and may themselves contain dots.
pub(super) fn split_qualified(text: &str) -> Option<(Option<String>, String)> {
  let raw = text.trim();
  if raw.is_empty() {
    return None;
  }
  let mut part_li: Vec<(bool, String)> = Vec::new();
  let mut current = String::new();
  let mut quoted = false;
  let mut part_quoted = false;
  let mut char_iter = raw.chars().peekable();
  while let Some(ch) = char_iter.next() {
    match ch {
      '"' if quoted && char_iter.peek() == Some(&'"') => {
        let _ = char_iter.next();
        current.push('"');
      }
      '"' => {
        quoted = !quoted;
        part_quoted = true;
      }
      '.' if !quoted => {
        part_li.push((part_quoted, take(&mut current)));
        part_quoted = false;
      }
      _ => current.push(ch),
    }
  }
  if quoted {
    return None;
  }
  part_li.push((part_quoted, current));
  let fold = |(is_quoted, part): (bool, String)| -> String {
    if is_quoted {
      part
    } else {
      part.trim().to_ascii_lowercase()
    }
  };
  if part_li.len() > 2 || part_li.iter().all(|(_, part)| part.trim().is_empty()) {
    return None;
  }
  let name = fold(part_li.pop()?);
  if name.is_empty() {
    return None;
  }
  Some((part_li.pop().map(fold), name))
}

pub(super) fn oid_to_sql_type(oid: u32) -> SqlType {
  OidMap::from_oid(Oid(oid))
    .or_else(|| OidMap::element_type(Oid(oid)).map(|_| SqlType::AnyArray))
    .unwrap_or(SqlType::Unknown)
}

/// PostgreSQL type name of one evaluated datum.
pub(super) fn datum_type_name(value: &OwnedDatum) -> String {
  let name = match value {
    OwnedDatum::Null => "unknown",
    OwnedDatum::Bool(_) => "boolean",
    OwnedDatum::Int1(_) => "i8",
    OwnedDatum::Uint1(_) => "u8",
    OwnedDatum::Int2(_) => "smallint",
    OwnedDatum::Uint2(_) => "u16",
    OwnedDatum::Int4(_) => "integer",
    OwnedDatum::Uint4(_) => "u32",
    OwnedDatum::Int8(_) => "bigint",
    OwnedDatum::Uint8(_) => "u64",
    OwnedDatum::Int128(_) => "i128",
    OwnedDatum::Uint128(_) => "u128",
    OwnedDatum::Float4(_) => "real",
    OwnedDatum::Float8(_) => "double precision",
    OwnedDatum::Text(_) => "text",
    OwnedDatum::Bytea(_) => "bytea",
    OwnedDatum::Uuid(_) => "uuid",
    OwnedDatum::Timestamp(_) => "timestamp with time zone",
    OwnedDatum::Date(_) => "date",
    OwnedDatum::Time(_) => "time without time zone",
    OwnedDatum::TimeTz(..) => "time with time zone",
    OwnedDatum::Interval(_) => "interval",
    OwnedDatum::Vector(_) => "vector",
    OwnedDatum::Oid(_) => "oid",
    OwnedDatum::Jsonb(_) => "jsonb",
    OwnedDatum::Inet(_) => "inet",
    OwnedDatum::Numeric(_) => "numeric",
    OwnedDatum::Array(array) => {
      return format!("{}[]", array.as_ref().elem_type().name());
    }
  };
  String::from(name)
}

pub(super) const KEYWORD_LI: &str = "abort,absolute,access,action,add,admin,after,aggregate,all,also,alter,always,analyse,analyze,and,any,array,as,asc,asensitive,assertion,assignment,asymmetric,at,atomic,attach,attribute,authorization,backward,before,begin,between,bigint,binary,bit,boolean,both,breadth,by,cache,call,called,cascade,cascaded,case,cast,catalog,catalog_name,chain,char,character,characteristics,check,checkpoint,class,close,cluster,coalesce,collate,collation,column,columns,comment,comments,commit,committed,compression,concurrently,configuration,conflict,connection,constraint,constraints,content,continue,conversion,copy,cost,create,cross,csv,cube,current,current_catalog,current_date,current_role,current_schema,current_time,current_timestamp,current_user,cursor,cycle,data,database,day,deallocate,dec,decimal,declare,default,defaults,deferrable,deferred,definer,delete,delimiter,delimiters,depends,depth,desc,detach,dictionary,disable,discard,distinct,do,document,domain,double,drop,each,else,enable,encoding,encrypted,end,enum,error,escape,event,except,exclude,excluding,exclusive,execute,exists,explain,expression,extension,external,extract,false,family,fetch,filter,finalize,first,float,following,for,force,foreign,format,forward,freeze,from,full,function,functions,generated,global,grant,granted,greatest,group,grouping,groups,handler,having,header,hold,hour,identity,if,ilike,immediate,immutable,implicit,import,in,include,including,increment,indent,index,indexes,inherit,inherits,initially,inline,inner,inout,input,insensitive,insert,instead,int,integer,intersect,interval,into,invoker,is,isnull,isolation,join,json,json_array,json_arrayagg,json_exists,json_object,json_objectagg,json_query,json_scalar,json_serialize,json_table,json_value,keep,key,keys,label,language,large,last,lateral,leading,leakproof,least,left,level,like,limit,listen,load,local,localtime,localtimestamp,location,lock,locked,logged,mapping,match,matched,materialized,maxvalue,merge,merge_action,method,minute,minvalue,mode,month,move,name,names,national,natural,nchar,nclob,new,next,nfc,nfd,nfkc,nfkd,no,none,nothing,not,notnull,nowait,null,nullif,nulls,numeric,object,of,off,offset,oids,old,omit,on,only,operator,option,options,or,order,ordinality,others,out,outer,over,overlaps,overlay,overriding,owned,owner,parallel,parameter,parser,partial,partition,passing,password,past,path,placing,plan,plans,policy,position,preceding,precision,prepare,prepared,preserve,primary,prior,privileges,procedural,procedure,procedures,program,publication,quote,range,read,real,reassign,recheck,recursive,ref,references,referencing,refresh,reindex,relative,release,rename,repeatable,replace,replica,reset,restart,restrict,return,returning,returns,revoke,right,role,rollback,rollup,routine,routines,row,rows,rule,savepoint,scalar,schema,schemas,scroll,search,second,security,select,sequence,sequences,serializable,server,session,session_user,set,sets,share,show,similar,simple,skip,smallint,snapshot,some,sql,stable,standalone,start,statement,statistics,stdin,stdout,storage,stored,strict,string,strip,subscription,substring,support,symmetric,sysid,system,system_user,table,tables,tablesample,tablespace,temp,template,temporary,text,then,ties,time,timestamp,to,trailing,transaction,transform,treat,trigger,trim,true,truncate,trusted,type,types,uescape,unbounded,uncommitted,unencrypted,union,unique,unknown,unlisten,unlogged,until,update,user,using,vacuum,valid,validate,validator,value,varchar,variadic,varying,verbose,version,view,views,volatile,when,where,whitespace,window,with,within,without,work,wrapper,write,xml,xmlattributes,xmlconcat,xmlelement,xmlexists,xmlforest,xmlnamespaces,xmlparse,xmlpi,xmlroot,xmlserialize,xmltable,year,yes,zone";
