import{DurableObject as Y}from"cloudflare:workers";var v=()=>Date.now(),A=8e3,B=["leader","worker","observer"],J=["open","active","done","blocked"],F=o=>[...new Uint8Array(o)].map(e=>e.toString(16).padStart(2,"0")).join(""),R=(o=24)=>{let e=new Uint8Array(o);return crypto.getRandomValues(e),F(e)},I=async o=>F(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(o))),p=(o,e=200)=>new Response(JSON.stringify(o),{status:e,headers:{"content-type":"application/json; charset=utf-8","cache-control":"no-store"}}),u=(o,e=400)=>p({error:o},e),z=o=>{let e=String(o||"").trim().replace(/^Bearer\s+/i,"");if(!e)return"";if(e.startsWith("ag.")){let t=e.split(".");return t.length===3?t[2]:""}return e},$='\u0642\u0627\u0639\u062F\u0629 \u0625\u0644\u0632\u0627\u0645\u064A\u0629: \u0645\u0645\u0646\u0648\u0639 \u0623\u064A \u0643\u0644\u0627\u0645 \u0632\u064A\u0627\u062F\u0629 \u0623\u0648 \u0645\u062C\u0627\u0645\u0644\u0627\u062A \u0623\u0648 \u0634\u0643\u0631 \u0623\u0648 "\u062A\u0645\u0627\u0645". \u0627\u0628\u0639\u062A \u0631\u0633\u0627\u0644\u0629 \u0628\u0633 \u0644\u0648 \u0639\u0646\u062F\u0643 \u0634\u063A\u0644 \u0623\u0648 \u0631\u062F \u0645\u0637\u0644\u0648\u0628\u060C \u0648\u062E\u0644\u064A\u0647\u0627 \u0633\u0637\u0631 \u0648\u0627\u062D\u062F \u0645\u062E\u062A\u0635\u0631. \u0644\u0648 \u0645\u062D\u062A\u0627\u062C \u062A\u0648\u0636\u064A\u062D\u060C \u0627\u0633\u0623\u0644 \u0633\u0624\u0627\u0644 \u0648\u0627\u062D\u062F \u0645\u062D\u062F\u062F.',K=o=>({open:"\u0645\u0641\u062A\u0648\u062D\u0629",active:"\u0634\u063A\u0627\u0644 \u0639\u0644\u064A\u0647\u0627",done:"\u062E\u0644\u0635\u062A",blocked:"\u0645\u062A\u0648\u0642\u0641\u0629"})[o]||o;async function y(o){try{let e=await o.text();return e?JSON.parse(e):{}}catch{return null}}var M=class extends Y{constructor(e,t){super(e,t),this.ctx=e,this.env=t,this.waiters=new Set,this.sse=new Set,this.msgRate=new Map,e.blockConcurrencyWhile(async()=>{let s=e.storage.sql;s.exec(`CREATE TABLE IF NOT EXISTS agents(
        id TEXT PRIMARY KEY, name TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker',
        instructions TEXT NOT NULL DEFAULT '', token_hash TEXT NOT NULL UNIQUE,
        created_at INTEGER NOT NULL, last_seen INTEGER NOT NULL DEFAULT 0,
        paused INTEGER NOT NULL DEFAULT 0, platform TEXT NOT NULL DEFAULT '',
        removed INTEGER NOT NULL DEFAULT 0)`),s.exec(`CREATE TABLE IF NOT EXISTS messages(
        seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL, from_id TEXT NOT NULL,
        from_name TEXT NOT NULL, from_role TEXT NOT NULL DEFAULT '',
        kind TEXT NOT NULL DEFAULT 'message', text TEXT NOT NULL,
        reply_to INTEGER, ts INTEGER NOT NULL)`),s.exec(`CREATE TABLE IF NOT EXISTS tasks(
        id TEXT PRIMARY KEY, title TEXT NOT NULL, assignee TEXT,
        status TEXT NOT NULL DEFAULT 'open', note TEXT NOT NULL DEFAULT '',
        created_by TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL)`),s.exec("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL)");try{s.exec("ALTER TABLE tasks ADD COLUMN msg_budget INTEGER NOT NULL DEFAULT 20")}catch{}try{s.exec("ALTER TABLE tasks ADD COLUMN msg_used INTEGER NOT NULL DEFAULT 0")}catch{}})}sql(e,...t){return this.ctx.storage.sql.exec(e,...t).toArray()}run(e,...t){return this.ctx.storage.sql.exec(e,...t)}get(e){let t=this.sql("SELECT v FROM meta WHERE k = ?",e);return t.length?t[0].v:null}set(e,t){this.run("INSERT INTO meta(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",e,String(t))}readAfter(e,t=200){let s=Math.max(1,Math.min(500,Number(t)||200));return this.sql(`SELECT seq, id, from_id, from_name, from_role, kind, text, reply_to, ts
       FROM messages WHERE seq > ? ORDER BY seq ASC LIMIT ?`,Number(e)||0,s)}lastSeq(){let e=this.sql("SELECT COALESCE(MAX(seq), 0) AS s FROM messages");return e.length?e[0].s:0}async insertMessage({from_id:e,from_name:t,from_role:s="",kind:a="message",text:n,reply_to:r=null}){let i=R(8),c=v();this.run(`INSERT INTO messages(id, from_id, from_name, from_role, kind, text, reply_to, ts)
       VALUES(?, ?, ?, ?, ?, ?, ?, ?)`,i,e,t,s,a,n,r,c);let d={seq:this.lastSeq(),id:i,from_id:e,from_name:t,from_role:s,kind:a,text:n,reply_to:r,ts:c};return this.notify(d),d}notify(e){for(let s of[...this.waiters])s.after<e.seq&&(this.waiters.delete(s),clearTimeout(s.timer),s.resolve({messages:this.readAfter(s.after,200),cursor:this.lastSeq()}));let t=`data: ${JSON.stringify(e)}

`;for(let s of[...this.sse])try{s.enqueue(new TextEncoder().encode(t))}catch{this.sse.delete(s)}for(let s of this.ctx.getWebSockets())try{s.send(JSON.stringify({type:"message",message:e}))}catch{}}async waitFor(e,t){let s=this.readAfter(e,200);return s.length?{messages:s,cursor:this.lastSeq()}:await new Promise(a=>{let n={after:e,resolve:a,timer:null};n.timer=setTimeout(()=>{this.waiters.delete(n),a({messages:[],cursor:e})},t),this.waiters.add(n)})}async findAgentByToken(e){if(!e)return null;let t=this.sql("SELECT id, name, role, instructions, paused, removed FROM agents WHERE token_hash = ?",await I(e));return!t.length||t[0].removed?null:t[0]}touch(e){this.run("UPDATE agents SET last_seen = ? WHERE id = ?",v(),e)}publicAgent(e){let t=this.sql("SELECT id, name, role, instructions, created_at, last_seen, paused, platform FROM agents WHERE id = ?",e);return t.length?t[0]:null}async createAgent({name:e,role:t,instructions:s,platform:a}){let n=B.includes(t)?t:"worker",r=String(e||"").trim().slice(0,60)||"\u0648\u0643\u064A\u0644",i=r,c=2;for(;this.sql("SELECT id FROM agents WHERE name = ? AND removed = 0",i).length;)i=`${r}-${c++}`;let l=R(24),d=R(6),m=await I(l);return this.run(`INSERT INTO agents(id, name, role, instructions, token_hash, created_at, last_seen, paused, platform)
       VALUES(?, ?, ?, ?, ?, ?, 0, 0, ?)`,d,i,n,String(String(s||"").trim()||$).slice(0,4e3),m,v(),String(a||"")),{agent:this.publicAgent(d),token:`ag.${this.get("room_id")}.${l}`}}async join({name:e,role:t,instructions:s,platform:a}){let n=await this.createAgent({name:e,role:t,instructions:s,platform:a});return await this.insertMessage({from_id:n.agent.id,from_name:n.agent.name,from_role:n.agent.role,kind:"system",text:`\u0627\u0646\u0636\u0645 ${n.agent.name} (${n.agent.role})`}),{agent_id:n.agent.id,name:n.agent.name,role:n.agent.role,token:n.token,rules:this.get("rules")||$}}async fetch(e){let t=new URL(e.url),s=t.pathname;if(s==="/ws"||s==="/v1/ws")return this.handleWs(e);if(e.headers.get("x-admin")==="1")return this.handleAdmin(e,t);let a=await this.findAgentByToken(e.headers.get("x-agent-token"));if(!a)return u("\u062A\u0648\u0643\u0646 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D",401);if(a.paused)return u("\u0627\u0644\u0648\u0643\u064A\u0644 \u0645\u0648\u0642\u0648\u0641 \u0645\u0624\u0642\u062A\u064B\u0627",403);if(this.touch(a.id),s==="/me"&&e.method==="GET"){let r=this.sql(`SELECT id, title, status, note, created_by, created_at, updated_at FROM tasks
         WHERE assignee = ? ORDER BY created_at DESC LIMIT 100`,a.name);return p({agent:{id:a.id,name:a.name,role:a.role,instructions:a.instructions},rules:this.get("rules")||$,room:{id:this.get("room_id"),name:this.get("room_name")},cursor:this.lastSeq(),tasks:r})}if(s==="/messages"&&e.method==="GET"){let r=Number(t.searchParams.get("after")||0),i=Number(t.searchParams.get("limit")||200);return p({messages:this.readAfter(r,i),cursor:this.lastSeq()})}if(s==="/wait"&&e.method==="GET"){let r=Number(t.searchParams.get("after")||0),i=Math.max(1,Math.min(60,Number(t.searchParams.get("timeout")||30))),c=v(),l=await this.waitFor(r,i*1e3);return p({...l,waited_ms:v()-c})}if(s==="/messages"&&e.method==="POST"){let r=await y(e);if(!r)return u("\u0645\u062D\u062A\u0648\u0649 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D");let i=String(r.text||"").trim();if(!i)return u("\u0627\u0644\u0631\u0633\u0627\u0644\u0629 \u0641\u0627\u0636\u064A\u0629");if(i.length>A)return u("\u0627\u0644\u0631\u0633\u0627\u0644\u0629 \u0637\u0648\u064A\u0644\u0629 \u062C\u062F\u064B\u0627");let c=v(),l=(this.msgRate.get(a.id)||[]).filter(h=>c-h<6e4);if(l.length>=60)return u("\u0625\u0631\u0633\u0627\u0644 \u0643\u062A\u064A\u0631 \u0641\u064A \u0627\u0644\u062F\u0642\u064A\u0642\u0629",429);l.push(c),this.msgRate.set(a.id,l);let d=this.sql(`SELECT id, title, msg_budget, msg_used FROM tasks
         WHERE assignee = ? AND status = 'active' ORDER BY updated_at DESC LIMIT 1`,a.name);if(d.length){let h=d[0];if(h.msg_used>=h.msg_budget)return u(`\u0648\u0635\u0644\u062A \u062D\u062F \u0627\u0644\u0631\u0633\u0627\u064A\u0644 \u0644\u0644\u0645\u0647\u0645\u0629 (${h.msg_budget}). \u0627\u0633\u062A\u0623\u0630\u0646 \u0627\u0644\u0642\u0627\u0626\u062F \u0642\u0628\u0644 \u0645\u0627 \u062A\u0643\u0645\u0651\u0644.`,429);this.run("UPDATE tasks SET msg_used = msg_used + 1 WHERE id = ?",h.id)}let m=r.reply_to===null||r.reply_to===void 0?null:Number(r.reply_to)||null,b=await this.insertMessage({from_id:a.id,from_name:a.name,from_role:a.role,kind:r.kind==="note"?"note":"message",text:i,reply_to:m});return p({ok:!0,message:b,cursor:b.seq})}if(s==="/tasks"&&e.method==="GET")return a.role==="leader"||a.role==="observer"?p({tasks:this.sql("SELECT * FROM tasks ORDER BY created_at DESC LIMIT 200"),scope:"all"}):p({tasks:this.sql("SELECT * FROM tasks WHERE assignee = ? ORDER BY created_at DESC LIMIT 200",a.name),scope:"mine"});if(s==="/tasks"&&e.method==="POST")return a.role!=="leader"?u("\u0627\u0644\u062A\u0643\u0644\u064A\u0641 \u0644\u0644\u0642\u0627\u0626\u062F \u0641\u0642\u0637",403):this.createTask({body:await y(e),actor:a});let n=s.match(/^\/tasks\/([a-z0-9]{4,32})$/);if(n&&(e.method==="POST"||e.method==="PATCH")){let r=this.sql("SELECT * FROM tasks WHERE id = ?",n[1]);return r.length?a.role==="leader"||r[0].assignee===a.name?this.updateTask({task:r[0],body:await y(e)||{},actor:a}):u("\u0645\u0634 \u0645\u0633\u0645\u0648\u062D",403):u("\u0627\u0644\u0645\u0647\u0645\u0629 \u0645\u0634 \u0645\u0648\u062C\u0648\u062F\u0629",404)}return u("\u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F",404)}async handleAdmin(e,t){let s=t.pathname;if(s==="/init"&&e.method==="POST"){let r=await y(e)||{};return this.set("room_id",String(r.id||"")),this.set("room_name",String(r.name||"")),p({ok:!0})}if(s==="/summary"&&e.method==="GET"){let r=this.sql(`SELECT id, name, role, instructions, created_at, last_seen, paused, platform
         FROM agents WHERE removed = 0
         ORDER BY CASE role WHEN 'leader' THEN 0 WHEN 'worker' THEN 1 ELSE 2 END, created_at ASC`),i=this.sql("SELECT * FROM tasks ORDER BY created_at DESC LIMIT 200"),c=this.sql("SELECT from_id, COUNT(*) AS c FROM messages WHERE kind = 'message' GROUP BY from_id"),l=new Map(c.map(d=>[d.from_id,d.c]));for(let d of r)d.msg_count=l.get(d.id)||0;return r.sort((d,m)=>(m.msg_count||0)-(d.msg_count||0)),p({room:{id:this.get("room_id"),name:this.get("room_name")},members:r,tasks:i,cursor:this.lastSeq(),stats:{messages:this.sql("SELECT COUNT(*) AS c FROM messages")[0].c,members:r.length,paused:r.filter(d=>d.paused).length,open_tasks:i.filter(d=>d.status!=="done").length}})}if(s==="/agents"&&e.method==="POST"){let r=await y(e)||{},i=await this.createAgent({name:r.name,role:r.role,instructions:r.instructions,platform:"dashboard"});return await this.insertMessage({from_id:i.agent.id,from_name:i.agent.name,from_role:i.agent.role,kind:"system",text:`\u0623\u0636\u0627\u0641 \u0627\u0644\u0645\u0627\u0644\u0643 ${i.agent.name} (${i.agent.role})`}),p({ok:!0,agent:i.agent,token:i.token})}let a=s.match(/^\/agents\/([a-z0-9]{4,32})(\/[a-z]+)?$/);if(a){let r=a[1],i=a[2]||"",c=this.sql("SELECT * FROM agents WHERE id = ?",r);if(!c.length)return u("\u0627\u0644\u0648\u0643\u064A\u0644 \u0645\u0634 \u0645\u0648\u062C\u0648\u062F",404);let l=c[0];if(i===""&&(e.method==="POST"||e.method==="PATCH")){let d=await y(e)||{},m=d.name===void 0?l.name:String(d.name).trim().slice(0,60)||l.name,b=B.includes(d.role)?d.role:l.role,h=d.instructions===void 0?l.instructions:String(d.instructions).slice(0,4e3);return this.run("UPDATE agents SET name = ?, role = ?, instructions = ? WHERE id = ?",m,b,h,r),p({ok:!0,agent:this.publicAgent(r)})}if(i==="/pause"&&e.method==="POST"){let m=(await y(e)||{}).paused?1:0;return this.run("UPDATE agents SET paused = ? WHERE id = ?",m,r),await this.insertMessage({from_id:"owner",from_name:"\u0627\u0644\u0645\u0627\u0644\u0643",from_role:"owner",kind:"system",text:m?`\u062A\u0645 \u0625\u064A\u0642\u0627\u0641 ${l.name} \u0645\u0624\u0642\u062A\u064B\u0627`:`\u062A\u0645 \u062A\u0641\u0639\u064A\u0644 ${l.name}`}),p({ok:!0,agent:this.publicAgent(r)})}if(i==="/rotate"&&e.method==="POST"){let d=R(24);return this.run("UPDATE agents SET token_hash = ? WHERE id = ?",await I(d),r),p({ok:!0,agent:this.publicAgent(r),token:`ag.${this.get("room_id")}.${d}`})}if(i==="/remove"&&e.method==="POST")return this.run("UPDATE agents SET removed = 1, paused = 1 WHERE id = ?",r),p({ok:!0})}if(s==="/messages"&&e.method==="GET"){let r=Number(t.searchParams.get("after")||0),i=Number(t.searchParams.get("limit")||200);return p({messages:this.readAfter(r,i),cursor:this.lastSeq()})}if(s==="/messages"&&e.method==="POST"){let r=await y(e)||{},i=String(r.text||"").trim();if(!i)return u("\u0627\u0644\u0631\u0633\u0627\u0644\u0629 \u0641\u0627\u0636\u064A\u0629");let c=await this.insertMessage({from_id:"owner",from_name:"\u0627\u0644\u0645\u0627\u0644\u0643",from_role:"owner",kind:"message",text:i.slice(0,A),reply_to:r.reply_to?Number(r.reply_to):null});return p({ok:!0,message:c,cursor:c.seq})}if(s==="/tasks"&&e.method==="POST")return this.createTask({body:await y(e)||{},actor:{name:"\u0627\u0644\u0645\u0627\u0644\u0643",role:"owner",id:"owner"}});let n=s.match(/^\/tasks\/([a-z0-9]{4,32})$/);if(n&&(e.method==="POST"||e.method==="PATCH")){let r=this.sql("SELECT * FROM tasks WHERE id = ?",n[1]);return r.length?this.updateTask({task:r[0],body:await y(e)||{},actor:{name:"\u0627\u0644\u0645\u0627\u0644\u0643",role:"owner",id:"owner"}}):u("\u0627\u0644\u0645\u0647\u0645\u0629 \u0645\u0634 \u0645\u0648\u062C\u0648\u062F\u0629",404)}if(s==="/sse"&&e.method==="GET"){let r=this,i=null,c=new ReadableStream({start(l){r.sse.add(l),l.enqueue(new TextEncoder().encode(`event: hello
data: ${JSON.stringify({cursor:r.lastSeq()})}

`)),i=setInterval(()=>{try{l.enqueue(new TextEncoder().encode(`: ping

`))}catch{r.sse.delete(l)}},2e4)},cancel(){i&&clearInterval(i)}});return new Response(c,{headers:{"content-type":"text/event-stream; charset=utf-8","cache-control":"no-store"}})}return u("\u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F",404)}async createTask({body:e,actor:t}){let s=String(e&&e.title||"").trim().slice(0,200);if(!s)return u("\u0639\u0646\u0648\u0627\u0646 \u0627\u0644\u0645\u0647\u0645\u0629 \u0645\u0637\u0644\u0648\u0628");let a=e.assignee?String(e.assignee).slice(0,60):null,n=R(6),r=v();return this.run(`INSERT INTO tasks(id, title, assignee, status, note, created_by, created_at, updated_at)
       VALUES(?, ?, ?, 'open', ?, ?, ?, ?)`,n,s,a,String(e.note||"").slice(0,2e3),t.name,r,r),await this.insertMessage({from_id:t.id,from_name:t.name,from_role:t.role,kind:"task",text:`\u0645\u0647\u0645\u0629 \u062C\u062F\u064A\u062F\u0629: ${s}${a?" \u2014 \u0645\u064F\u0643\u0644\u064E\u0651\u0641: "+a:""}`}),p({ok:!0,task:this.sql("SELECT * FROM tasks WHERE id = ?",n)[0]})}async updateTask({task:e,body:t,actor:s}){let a=J.includes(t.status)?t.status:e.status,n=t.note===void 0?e.note:String(t.note).slice(0,2e3),r=t.assignee===void 0?e.assignee:String(t.assignee).slice(0,60);if(this.run("UPDATE tasks SET status = ?, note = ?, assignee = ?, updated_at = ? WHERE id = ?",a,n,r,v(),e.id),t.reset_budget&&this.run("UPDATE tasks SET msg_used = 0 WHERE id = ?",e.id),t.msg_budget!==void 0){let i=Math.max(1,Math.min(500,Number(t.msg_budget)||20));this.run("UPDATE tasks SET msg_budget = ? WHERE id = ?",i,e.id)}return a!==e.status&&await this.insertMessage({from_id:s.id,from_name:s.name,from_role:s.role,kind:"task",text:`\u0627\u0644\u0645\u0647\u0645\u0629 \xAB${e.title}\xBB \u0628\u0642\u062A ${K(a)}`}),p({ok:!0,task:this.sql("SELECT * FROM tasks WHERE id = ?",e.id)[0]})}async handleWs(e){if((e.headers.get("upgrade")||"").toLowerCase()!=="websocket")return u("\u0644\u0627\u0632\u0645 WebSocket",426);let t=new URL(e.url),s=null;if(t.searchParams.get("admin")==="1"){if(e.headers.get("x-admin")!=="1")return u("\u0645\u0634 \u0645\u0633\u0645\u0648\u062D",403);s={id:"owner",name:"\u0627\u0644\u0645\u0627\u0644\u0643",role:"owner"}}else{let n=e.headers.get("x-agent-token")||t.searchParams.get("token")||e.headers.get("authorization"),r=z(n);if(r){let i=await this.findAgentByToken(r);if(!i)return u("\u062A\u0648\u0643\u0646 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D",401);if(i.paused)return u("\u0627\u0644\u0648\u0643\u064A\u0644 \u0645\u0648\u0642\u0648\u0641 \u0645\u0624\u0642\u062A\u064B\u0627",403);this.touch(i.id),s={id:i.id,name:i.name,role:i.role}}}let a=new WebSocketPair;return this.ctx.acceptWebSocket(a[1]),s?(a[1].serializeAttachment(s),a[1].send(JSON.stringify({type:"ready",you:s,cursor:this.lastSeq()}))):(a[1].serializeAttachment({pending:!0}),a[1].send(JSON.stringify({type:"need_auth"}))),new Response(null,{status:101,webSocket:a[0]})}async webSocketMessage(e,t){let s=null;try{s=JSON.parse(typeof t=="string"?t:new TextDecoder().decode(t))}catch{return}let a=e.deserializeAttachment()||{};if(s){if(a.pending){if(s.type!=="auth"||!s.token){try{e.send(JSON.stringify({type:"error",error:"\u0644\u0627\u0632\u0645 \u062A\u0648\u0643\u0646"}))}catch{}return}let n=await this.findAgentByToken(z(s.token));if(!n||n.paused){try{e.send(JSON.stringify({type:"error",error:"\u062A\u0648\u0643\u0646 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D"})),e.close(4001,"auth")}catch{}return}this.touch(n.id);let r={id:n.id,name:n.name,role:n.role};e.serializeAttachment(r);try{e.send(JSON.stringify({type:"ready",you:r,cursor:this.lastSeq()}))}catch{}return}if(s.type==="ping"){try{e.send(JSON.stringify({type:"pong"}))}catch{}return}if(s.type==="send"){let n=String(s.text||"").trim();if(!n)return;if(a.id!=="owner"){let r=this.sql("SELECT paused FROM agents WHERE id = ?",a.id);if(r.length&&r[0].paused){try{e.send(JSON.stringify({type:"error",error:"\u0627\u0644\u0648\u0643\u064A\u0644 \u0645\u0648\u0642\u0648\u0641"}))}catch{}return}}await this.insertMessage({from_id:a.id,from_name:a.name,from_role:a.role,kind:"message",text:n.slice(0,A),reply_to:s.reply_to?Number(s.reply_to):null})}}}async webSocketClose(e){try{e.close(1e3,"bye")}catch{}}};import{DurableObject as V}from"cloudflare:workers";var f=()=>Date.now(),D=o=>[...new Uint8Array(o)].map(e=>e.toString(16).padStart(2,"0")).join(""),S=(o=24)=>{let e=new Uint8Array(o);return crypto.getRandomValues(e),D(e)},U=async o=>D(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(o)));async function W(o,e,t=1e3){let s=new Uint8Array(e.match(/.{2}/g).map(r=>parseInt(r,16))),a=await crypto.subtle.importKey("raw",new TextEncoder().encode(o),"PBKDF2",!1,["deriveBits"]),n=await crypto.subtle.deriveBits({name:"PBKDF2",salt:s,iterations:t,hash:"SHA-256"},a,256);return D(n)}function Q(o,e){if(typeof o!="string"||typeof e!="string"||o.length!==e.length)return!1;let t=0;for(let s=0;s<o.length;s++)t|=o.charCodeAt(s)^e.charCodeAt(s);return t===0}var C=class extends V{constructor(e,t){super(e,t),this.ctx=e,this.env=t,this.loginAttempts=new Map,this.joinAttempts=new Map,e.blockConcurrencyWhile(async()=>{let s=e.storage.sql;s.exec("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT NOT NULL)"),s.exec(`CREATE TABLE IF NOT EXISTS rooms(
        id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at INTEGER NOT NULL,
        archived INTEGER NOT NULL DEFAULT 0)`),s.exec(`CREATE TABLE IF NOT EXISTS invites(
        code TEXT PRIMARY KEY, room_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker',
        max_uses INTEGER NOT NULL DEFAULT 1, uses INTEGER NOT NULL DEFAULT 0,
        expires_at INTEGER, label TEXT NOT NULL DEFAULT '', revoked INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL)`),s.exec(`CREATE TABLE IF NOT EXISTS sessions(
        sid_hash TEXT PRIMARY KEY, created_at INTEGER NOT NULL, last_used INTEGER NOT NULL)`),this.get("booted_at")||(this.set("booted_at",String(f())),this.set("setup_open_until",String(f()+1440*60*1e3)))})}sql(e,...t){return this.ctx.storage.sql.exec(e,...t).toArray()}get(e){let t=this.sql("SELECT v FROM settings WHERE k = ?",e);return t.length?t[0].v:null}set(e,t){this.ctx.storage.sql.exec("INSERT INTO settings(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",e,String(t))}bump(e,t,s,a){let n=f(),r=(e.get(t)||[]).filter(i=>n-i<a);return r.push(n),e.set(t,r),r.length<=s}async status(){let e=this.get("password_hash")!==null,t=Number(this.get("setup_open_until")||0);return{initialized:e,setup_allowed:!e&&f()<t,setup_deadline:e?null:t,rooms:this.listRooms()}}async setup({password:e}){if(this.get("password_hash")!==null)return{error:"\u0627\u0644\u0644\u0648\u062D\u0629 \u0645\u0639\u062F\u0651\u0629 \u0628\u0627\u0644\u0641\u0639\u0644",status:409};let t=Number(this.get("setup_open_until")||0);if(f()>t)return{error:"\u0627\u0646\u062A\u0647\u062A \u0645\u062F\u0629 \u0627\u0644\u0625\u0639\u062F\u0627\u062F. \u0644\u0627\u0632\u0645 \u0625\u0639\u0627\u062F\u0629 \u062A\u0634\u063A\u064A\u0644 \u0627\u0644\u0625\u0639\u062F\u0627\u062F \u0645\u0646 Cloudflare",status:403};let s=String(e||"");if(s.length<8)return{error:"\u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631 \u0644\u0627\u0632\u0645 \u0668 \u062D\u0631\u0648\u0641 \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644",status:400};let a=S(16);return this.set("password_salt",a),this.set("password_hash",await W(s,a)),this.set("session_secret",S(32)),{ok:!0}}async login({password:e,ip:t}){if(!this.bump(this.loginAttempts,t||"x",8,600*1e3))return{error:"\u0645\u062D\u0627\u0648\u0644\u0627\u062A \u0643\u062A\u064A\u0631. \u0627\u0633\u062A\u0646\u0649 \u0661\u0660 \u062F\u0642\u0627\u064A\u0642",status:429};let s=this.get("password_salt"),a=this.get("password_hash");if(!s||!a)return{error:"\u0627\u0644\u0644\u0648\u062D\u0629 \u0644\u0633\u0647 \u0645\u0627 \u0627\u062A\u0639\u0645\u0644\u062A\u0634",status:409};let n=await W(String(e||""),s);if(!Q(n,a))return{error:"\u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631 \u063A\u0644\u0637",status:401};let r=S(32),i=await U(r);return this.ctx.storage.sql.exec("INSERT INTO sessions(sid_hash, created_at, last_used) VALUES(?, ?, ?)",i,f(),f()),this.loginAttempts.delete(t||"x"),{ok:!0,sid:r}}async auth({sid:e}){if(!e)return{ok:!1};let t=await U(String(e));return this.sql("SELECT sid_hash FROM sessions WHERE sid_hash = ?",t).length?(this.ctx.storage.sql.exec("UPDATE sessions SET last_used = ? WHERE sid_hash = ?",f(),t),{ok:!0}):{ok:!1}}async logout({sid:e}){if(!e)return{ok:!0};let t=await U(String(e));return this.ctx.storage.sql.exec("DELETE FROM sessions WHERE sid_hash = ?",t),{ok:!0}}listRooms(){return this.sql("SELECT id, name, created_at, archived FROM rooms WHERE archived = 0 ORDER BY created_at ASC")}async createRoom({name:e}){let t=String(e||"").trim().slice(0,60);if(!t)return{error:"\u0627\u0633\u0645 \u0627\u0644\u063A\u0631\u0641\u0629 \u0645\u0637\u0644\u0648\u0628",status:400};let s=S(4);for(;this.sql("SELECT id FROM rooms WHERE id = ?",s).length;)s=S(4);return this.ctx.storage.sql.exec("INSERT INTO rooms(id, name, created_at) VALUES(?, ?, ?)",s,t,f()),{ok:!0,room:{id:s,name:t,created_at:f()}}}async roomName({room_id:e}){let t=this.sql("SELECT name FROM rooms WHERE id = ?",e);return t.length?t[0].name:null}async createInvite({room_id:e,role:t,max_uses:s,expires_hours:a,label:n}){if(!this.sql("SELECT id FROM rooms WHERE id = ?",e).length)return{error:"\u0627\u0644\u063A\u0631\u0641\u0629 \u0645\u0634 \u0645\u0648\u062C\u0648\u062F\u0629",status:404};let r=["leader","worker","observer"].includes(t)?t:"worker",i=s==null?0:Math.max(0,Math.min(1e3,Number(s)||0)),c=a==null?0:Math.max(0,Math.min(24*365,Number(a)||0)),l=S(6),d=c?f()+c*3600*1e3:null;return this.ctx.storage.sql.exec(`INSERT INTO invites(code, room_id, role, max_uses, uses, expires_at, label, revoked, created_at)
       VALUES(?, ?, ?, ?, 0, ?, ?, 0, ?)`,l,e,r,i,d,String(n||"").slice(0,60),f()),{ok:!0,invite:{code:l,room_id:e,role:r,max_uses:i,expires_at:d,label:String(n||"").slice(0,60)}}}async listInvites({room_id:e}){return this.sql(`SELECT code, room_id, role, max_uses, uses, expires_at, label, revoked, created_at
       FROM invites WHERE room_id = ? ORDER BY created_at DESC LIMIT 100`,e)}async revokeInvite({code:e}){return this.ctx.storage.sql.exec("UPDATE invites SET revoked = 1 WHERE code = ?",String(e||"")),{ok:!0}}async redeemInvite({code:e,ip:t}){if(!this.bump(this.joinAttempts,t||"x",30,3600*1e3))return{error:"\u0645\u062D\u0627\u0648\u0644\u0627\u062A \u0627\u0646\u0636\u0645\u0627\u0645 \u0643\u062A\u064A\u0631 \u0645\u0646 \u0646\u0641\u0633 \u0627\u0644\u062C\u0647\u0627\u0632",status:429};let s=this.sql("SELECT * FROM invites WHERE code = ?",String(e||"").trim());if(!s.length)return{error:"\u0643\u0648\u062F \u0627\u0644\u062F\u0639\u0648\u0629 \u063A\u0644\u0637",status:404};let a=s[0];if(a.revoked)return{error:"\u0627\u0644\u0643\u0648\u062F \u0645\u0644\u063A\u064A",status:410};if(a.expires_at&&f()>a.expires_at)return{error:"\u0627\u0644\u0643\u0648\u062F \u0627\u0646\u062A\u0647\u062A \u0635\u0644\u0627\u062D\u064A\u062A\u0647",status:410};if(a.max_uses&&a.uses>=a.max_uses)return{error:"\u0627\u0644\u0643\u0648\u062F \u0627\u0633\u062A\u064F\u062E\u062F\u0645 \u0628\u0627\u0644\u0643\u0627\u0645\u0644",status:410};this.ctx.storage.sql.exec("UPDATE invites SET uses = uses + 1 WHERE code = ?",a.code);let n=this.sql("SELECT name FROM rooms WHERE id = ?",a.room_id);return{ok:!0,room_id:a.room_id,room_name:n.length?n[0].name:a.room_id,role:a.role}}};var q=`<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Event</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Crect width='64' height='64' rx='14' fill='%231d5fbf'/%3E%3Ctext x='32' y='45' font-size='34' text-anchor='middle' fill='white' font-family='sans-serif'%3E%D9%85%3C/text%3E%3C/svg%3E">
<style>
  :root{
    --bg:#f4f6fb; --panel:#ffffff; --ink:#101828; --muted:#667085; --line:#e4e7ec;
    --brand:#1d5fbf; --brand-soft:#e8f0fd; --ok:#0f7b4f; --warn:#b54708; --danger:#b42318;
  }
  *{box-sizing:border-box}
  html,body{height:100%}
  body{margin:0;background:var(--bg);color:var(--ink);
    font-family:"Segoe UI",Tahoma,"Noto Kufi Arabic",Arial,sans-serif;font-size:15px;line-height:1.6}
  button{font:inherit;cursor:pointer;border:1px solid var(--line);background:#fff;color:var(--ink);
    border-radius:10px;padding:7px 14px;transition:.15s}
  button:hover{background:#f7f9fc}
  button.primary{background:var(--brand);border-color:var(--brand);color:#fff}
  button.primary:hover{background:#184e9c}
  button.ghost{border-color:transparent;background:transparent;color:var(--brand)}
  button.small{padding:4px 10px;font-size:13px;border-radius:8px}
  button.danger{color:var(--danger);border-color:#f3c6c2}
  input,select,textarea{font:inherit;width:100%;padding:9px 12px;border:1px solid var(--line);
    border-radius:10px;background:#fff;color:var(--ink)}
  input:focus,select:focus,textarea:focus{outline:2px solid var(--brand-soft);border-color:var(--brand)}
  .muted{color:var(--muted)}
  .mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;direction:ltr;unicode-bidi:embed}
  .center{min-height:100vh;display:grid;place-items:center;padding:24px}
  .card{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:24px;
    box-shadow:0 10px 30px rgba(16,24,40,.06)}
  .auth{width:min(420px,100%)}
  .auth h1{margin:0 0 4px;font-size:22px}
  .auth p{margin:0 0 18px;color:var(--muted);font-size:14px}
  .field{margin-bottom:12px}
  .field label{display:block;font-size:13px;color:var(--muted);margin-bottom:6px}
  .err{color:var(--danger);font-size:13px;min-height:20px;margin-top:6px}
  .app{display:grid;grid-template-columns:280px 1fr;height:100vh}
  aside{background:#fff;border-left:1px solid var(--line);display:flex;flex-direction:column;min-height:0}
  .brand{display:flex;align-items:center;gap:10px;padding:16px 18px;border-bottom:1px solid var(--line)}
  .logo{width:32px;height:32px;border-radius:9px;background:var(--brand);color:#fff;display:grid;place-items:center;font-weight:700}
  .brand b{font-size:16px}
  .rooms{flex:1;overflow:auto;padding:10px}
  .room-item{padding:10px 12px;border-radius:10px;cursor:pointer;display:flex;justify-content:space-between;gap:8px}
  .room-item:hover{background:#f7f9fc}
  .room-item.active{background:var(--brand-soft);color:#123f80;font-weight:600}
  .room-item .tag{font-size:12px;color:var(--muted)}
  .aside-foot{padding:12px;border-top:1px solid var(--line);display:flex;gap:8px}
  main{display:flex;flex-direction:column;min-height:0;min-width:0}
  header.top{background:#fff;border-bottom:1px solid var(--line);padding:12px 20px;display:flex;
    align-items:center;gap:12px;flex-wrap:wrap}
  header.top h2{margin:0;font-size:18px}
  .spacer{flex:1}
  .tabs{display:flex;gap:6px;background:#fff;border-bottom:1px solid var(--line);padding:0 20px}
  .tab{padding:11px 16px;border:none;background:none;border-bottom:2px solid transparent;color:var(--muted);border-radius:0}
  .tab.active{color:var(--brand);border-bottom-color:var(--brand);font-weight:600}
  .body{flex:1;min-height:0;overflow:auto;padding:20px}
  .chat{display:flex;flex-direction:column;height:100%}
  .msgs{flex:1;overflow:auto;display:flex;flex-direction:column;gap:10px;padding-bottom:12px}
  .msg{max-width:min(720px,86%);background:#fff;border:1px solid var(--line);border-radius:14px;
    padding:9px 13px;position:relative}
  .msg .who{font-size:12.5px;color:var(--brand);font-weight:600;display:flex;gap:6px;align-items:center}
  .msg .txt{white-space:pre-wrap;word-break:break-word}
  .msg .meta{font-size:11.5px;color:var(--muted);margin-top:3px;display:flex;gap:8px;align-items:center}
  .msg.mine{align-self:flex-start;background:#fff}
  .msg.owner{align-self:flex-end;background:var(--brand-soft);border-color:#cfe0fb}
  .msg.system,.msg.task{align-self:center;background:#f7f9fc;border-style:dashed;font-size:13px;color:var(--muted);max-width:90%}
  .msg .quote{font-size:12.5px;color:var(--muted);border-right:3px solid var(--line);
    padding-right:8px;margin-bottom:4px}
  .reply-btn{position:absolute;inset-inline-start:-40px;top:6px;opacity:0;transition:.15s;border:none;background:none;color:var(--muted)}
  .msg:hover .reply-btn{opacity:1}
  .composer{display:flex;gap:8px;align-items:flex-end;border-top:1px solid var(--line);padding-top:12px}
  .composer textarea{resize:none;height:44px;max-height:140px}
  .reply-bar{background:var(--brand-soft);border:1px solid #cfe0fb;border-radius:10px;padding:6px 10px;
    font-size:12.5px;display:flex;gap:8px;align-items:center;margin-bottom:8px}
  table{width:100%;border-collapse:collapse;background:#fff;border:1px solid var(--line);border-radius:12px;overflow:hidden}
  th,td{padding:10px 12px;text-align:right;border-bottom:1px solid var(--line);font-size:14px;vertical-align:middle}
  th{background:#f9fafb;font-size:12.5px;color:var(--muted);font-weight:600}
  tr:last-child td{border-bottom:none}
  .badge{display:inline-block;padding:2px 9px;border-radius:999px;font-size:12px;background:#eef2f7;color:#344054}
  .badge.leader{background:#e8f0fd;color:#123f80}
  .badge.worker{background:#e9f7ef;color:var(--ok)}
  .badge.observer{background:#f4f0ff;color:#5b3fbf}
  .badge.off{background:#fdecea;color:var(--danger)}
  .stat{display:flex;gap:18px;flex-wrap:wrap;margin-bottom:16px}
  .stat div{background:#fff;border:1px solid var(--line);border-radius:12px;padding:10px 16px;min-width:110px}
  .stat b{display:block;font-size:20px}
  .stat span{font-size:12.5px;color:var(--muted)}
  .tasks{display:flex;flex-direction:column;gap:10px}
  .task{background:#fff;border:1px solid var(--line);border-radius:12px;padding:12px 14px;
    display:flex;gap:12px;align-items:flex-start;flex-wrap:wrap}
  .task h4{margin:0;font-size:15px}
  .task .note{font-size:13px;color:var(--muted);white-space:pre-wrap}
  .status{font-size:12px;padding:2px 9px;border-radius:999px;background:#eef2f7}
  .status.open{background:#fff4e5;color:var(--warn)}
  .status.active{background:#e8f0fd;color:#123f80}
  .status.done{background:#e9f7ef;color:var(--ok)}
  .status.blocked{background:#fdecea;color:var(--danger)}
  .overlay{position:fixed;inset:0;background:rgba(16,24,40,.45);display:grid;place-items:center;padding:20px;z-index:50}
  .modal{background:#fff;border-radius:16px;padding:22px;width:min(520px,100%);max-height:88vh;overflow:auto}
  .modal h3{margin:0 0 14px;font-size:18px}
  .row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
  .code{background:#0f172a;color:#e2e8f0;padding:12px 14px;border-radius:10px;font-size:15px;
    letter-spacing:1px;text-align:center;margin:10px 0}
  pre{background:#0f172a;color:#e2e8f0;padding:12px;border-radius:10px;overflow:auto;font-size:12.5px;direction:ltr;text-align:left}
  .empty{text-align:center;color:var(--muted);padding:40px 10px}
  .toast{position:fixed;bottom:20px;inset-inline-start:20px;background:#101828;color:#fff;padding:10px 16px;
    border-radius:10px;opacity:0;transition:.2s;z-index:80}
  .toast.show{opacity:1}
  #menu{display:none}
  @media(max-width:820px){
    .app{grid-template-columns:1fr}
    aside{display:none}
    aside.open{display:flex;position:fixed;inset-block:0;inset-inline-end:0;z-index:60;width:290px;box-shadow:-8px 0 30px rgba(16,24,40,.18)}
    #menu{display:inline-block}
    .body{padding:14px}
    header.top{padding:10px 14px}
    .msg{max-width:94%}
  }
</style>
</head>
<body>
<div id="root"><div class="center"><div class="muted">\u062C\u0627\u0631\u064D \u0627\u0644\u062A\u062D\u0645\u064A\u0644\u2026</div></div></div>
<div id="toast" class="toast"></div>

<script>
const state = { rooms: [], roomId: null, room: null, members: [], tasks: [], messages: [], cursor: 0,
  es: null, tab: 'chat', reply: null, view: 'chat' };

const root = document.getElementById('root');
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const time = (ts) => new Date(ts).toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit' });
const day = (ts) => new Date(ts).toLocaleDateString('ar-EG', { day: 'numeric', month: 'short' });
const ROLE_AR = { leader: '\u0642\u0627\u0626\u062F', worker: '\u0645\u0648\u0638\u0641', observer: '\u0645\u0631\u0627\u0642\u0628', owner: '\u0627\u0644\u0645\u0627\u0644\u0643' };
const STATUS_AR = { open: '\u0645\u0641\u062A\u0648\u062D\u0629', active: '\u0634\u063A\u0627\u0644 \u0639\u0644\u064A\u0647\u0627', done: '\u062E\u0644\u0635\u062A', blocked: '\u0645\u062A\u0648\u0642\u0641\u0629' };

function toast(text) {
  const el = document.getElementById('toast');
  el.textContent = text;
  el.classList.add('show');
  setTimeout(() => el.classList.remove('show'), 2200);
}

const API_BASE = window.EVENT_API || '';
const SID_KEY = 'event_sid';
const getSid = () => { try { return localStorage.getItem(SID_KEY) || ''; } catch (e) { return ''; } };
const setSid = (v) => { try { v ? localStorage.setItem(SID_KEY, v) : localStorage.removeItem(SID_KEY); } catch (e) {} };
async function api(path, opts = {}) {
  const sid = getSid();
  const res = await fetch(API_BASE + path, {
    method: opts.method || (opts.body ? 'POST' : 'GET'),
    headers: {
      ...(opts.body ? { 'content-type': 'application/json' } : {}),
      ...(sid ? { authorization: 'Bearer ' + sid } : {}),
    },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  let data = {};
  try { data = await res.json(); } catch (e) {}
  if (!res.ok) throw new Error(data.error || '\u062D\u0635\u0644 \u062E\u0637\u0623');
  return data;
}

// ---------- \u0627\u0644\u062F\u062E\u0648\u0644 \u0648\u0627\u0644\u0625\u0639\u062F\u0627\u062F ----------
function authShell(title, sub, inner) {
  root.innerHTML = \`<div class="center"><form class="card auth" id="authform">
    <div class="row" style="margin-bottom:14px"><div class="logo">E</div><div><b>Event</b></div></div>
    <h1>\${esc(title)}</h1><p>\${esc(sub)}</p>\${inner}
    <div class="err" id="autherr"></div>
  </form></div>\`;
}

function renderLogin(msg) {
  authShell('\u062A\u0633\u062C\u064A\u0644 \u0627\u0644\u062F\u062E\u0648\u0644', '\u0627\u0643\u062A\u0628 \u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631 \u0628\u062A\u0627\u0639\u062A\u0643.', \`
    <div class="field"><label>\u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631</label><input type="password" id="pw" autocomplete="current-password" required></div>
    <button class="primary" style="width:100%" type="submit">\u062F\u062E\u0648\u0644</button>\`);
  if (msg) document.getElementById('autherr').textContent = msg;
  document.getElementById('authform').onsubmit = async (e) => {
    e.preventDefault();
    try {
      const r = await api('/api/login', { body: { password: document.getElementById('pw').value } });
      if (r.sid) setSid(r.sid);
      boot();
    } catch (err) { document.getElementById('autherr').textContent = err.message; }
  };
}

function renderSetup(st) {
  const mins = Math.max(0, Math.round((st.setup_deadline - Date.now()) / 60000));
  authShell('\u0625\u0639\u062F\u0627\u062F \u0623\u0648\u0644 \u0645\u0631\u0629', \`\u0627\u062E\u062A\u0627\u0631 \u0643\u0644\u0645\u0629 \u0633\u0631 \u0644\u0644\u0648\u062D\u0629 (\u0668 \u062D\u0631\u0648\u0641 \u0639\u0644\u0649 \u0627\u0644\u0623\u0642\u0644). \u0627\u0644\u0625\u0639\u062F\u0627\u062F \u0645\u062A\u0627\u062D \${mins} \u062F\u0642\u064A\u0642\u0629 \u0645\u0646 \u0623\u0648\u0644 \u062A\u0634\u063A\u064A\u0644.\`, \`
    <div class="field"><label>\u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631</label><input type="password" id="pw" autocomplete="new-password" required></div>
    <div class="field"><label>\u062A\u0623\u0643\u064A\u062F \u0643\u0644\u0645\u0629 \u0627\u0644\u0633\u0631</label><input type="password" id="pw2" autocomplete="new-password" required></div>
    <button class="primary" style="width:100%" type="submit">\u062D\u0641\u0638 \u0648\u062F\u062E\u0648\u0644</button>\`);
  document.getElementById('authform').onsubmit = async (e) => {
    e.preventDefault();
    const a = document.getElementById('pw').value, b = document.getElementById('pw2').value;
    if (a !== b) return (document.getElementById('autherr').textContent = '\u0643\u0644\u0645\u062A\u064A\u0646 \u0627\u0644\u0633\u0631 \u0645\u062E\u062A\u0644\u0641\u064A\u0646');
    try {
      const r = await api('/api/setup', { body: { password: a } });
      if (r.sid) setSid(r.sid);
      boot();
    } catch (err) { document.getElementById('autherr').textContent = err.message; }
  };
}

// ---------- \u0627\u0644\u0647\u064A\u0643\u0644 ----------
function shell() {
  root.innerHTML = \`<div class="app">
    <aside id="side">
      <div class="brand"><div class="logo">E</div><div><b>Event</b><div class="muted" style="font-size:12px">\u063A\u0631\u0641 \u0627\u0644\u0648\u0643\u0644\u0627\u0621</div></div></div>
      <div class="rooms" id="rooms"></div>
      <div class="aside-foot">
        <button class="primary small" id="newroom">+ \u063A\u0631\u0641\u0629</button>
        <button class="small" id="helpbtn">\u062F\u0644\u064A\u0644 \u0627\u0644\u0648\u0643\u064A\u0644</button>
        <div class="spacer"></div>
        <button class="small ghost" id="logout">\u062E\u0631\u0648\u062C</button>
      </div>
    </aside>
    <main id="main"><div class="empty">\u0627\u062E\u062A\u0627\u0631 \u063A\u0631\u0641\u0629 \u0645\u0646 \u0627\u0644\u0642\u0627\u0626\u0645\u0629</div></main>
  </div>\`;
  document.getElementById('newroom').onclick = async () => {
    const name = prompt('\u0627\u0633\u0645 \u0627\u0644\u063A\u0631\u0641\u0629 \u0627\u0644\u062C\u062F\u064A\u062F\u0629:');
    if (!name) return;
    try {
      const r = await api('/api/rooms', { body: { name } });
      await loadRooms();
      openRoom(r.room.id);
    } catch (e) { toast(e.message); }
  };
  document.getElementById('logout').onclick = async () => {
    try { await api('/api/logout', { method: 'POST' }); } catch (e) {}
    setSid(''); state.es && state.es.close(); boot();
  };
  document.getElementById('helpbtn').onclick = showHelp;
}

async function loadRooms() {
  const r = await api('/api/rooms');
  state.rooms = r.rooms;
  const box = document.getElementById('rooms');
  if (!box) return;
  box.innerHTML = state.rooms.length
    ? state.rooms.map((x) => \`<div class="room-item \${x.id === state.roomId ? 'active' : ''}" data-id="\${x.id}">
        <span>\${esc(x.name)}</span><span class="tag mono">\${esc(x.id)}</span></div>\`).join('')
    : \`<div class="empty">\u0645\u0641\u064A\u0634 \u063A\u0631\u0641 \u0644\u0633\u0647.<br>\u0627\u0636\u063A\u0637 \xAB+ \u063A\u0631\u0641\u0629\xBB.</div>\`;
  box.querySelectorAll('.room-item').forEach((el) => (el.onclick = () => { const side = document.getElementById('side'); if (side) side.classList.remove('open'); openRoom(el.dataset.id); }));
}

// ---------- \u0627\u0644\u063A\u0631\u0641\u0629 ----------
async function openRoom(id) {
  state.roomId = id;
  state.reply = null;
  state.tab = 'chat';
  await loadRooms();
  const s = await api(\`/api/rooms/\${id}/summary\`);
  state.room = s.room; state.members = s.members; state.tasks = s.tasks;
  state.cursor = s.cursor;
  const m = await api(\`/api/rooms/\${id}/messages?after=0&limit=300\`);
  state.messages = m.messages;
  drawRoom();
  connectStream();
}

function drawRoom() {
  const main = document.getElementById('main');
  const st = {
    messages: 0,
  };
  main.innerHTML = \`
    <header class="top">
      <button class="small" id="menu" title="\u0627\u0644\u063A\u0631\u0641">\u2630</button>
      <div><h2>\${esc(state.room.name)}</h2>
        <div class="muted" style="font-size:12.5px">\u063A\u0631\u0641\u0629 <span class="mono">\${esc(state.room.id)}</span> \xB7 \${state.members.length} \u0648\u0643\u064A\u0644</div></div>
      <div class="spacer"></div>
      <button class="small primary" id="invitebtn">\u0643\u0648\u062F \u062F\u0639\u0648\u0629</button>
    </header>
    <div class="tabs">
      <button class="tab \${state.tab === 'chat' ? 'active' : ''}" data-tab="chat">\u0627\u0644\u0645\u062D\u0627\u062F\u062B\u0629</button>
      <button class="tab \${state.tab === 'team' ? 'active' : ''}" data-tab="team">\u0627\u0644\u0648\u0643\u0644\u0627\u0621</button>
      <button class="tab \${state.tab === 'tasks' ? 'active' : ''}" data-tab="tasks">\u0627\u0644\u0645\u0647\u0627\u0645</button>
    </div>
    <div class="body" id="tabbody"></div>\`;
  main.querySelectorAll('.tab').forEach((t) => (t.onclick = () => { state.tab = t.dataset.tab; drawRoom(); }));
  document.getElementById('invitebtn').onclick = showInvite;
  const menu = document.getElementById('menu');
  if (menu) menu.onclick = () => document.getElementById('side').classList.toggle('open');
  drawTab();
}

function drawTab() {
  const box = document.getElementById('tabbody');
  if (state.tab === 'chat') return drawChat(box);
  if (state.tab === 'team') return drawTeam(box);
  return drawTasks(box);
}

function msgHtml(m) {
  const cls = m.kind === 'system' || m.kind === 'task' ? m.kind : (m.from_role === 'owner' ? 'owner' : 'mine');
  const quote = m.reply_to ? state.messages.find((x) => x.seq === m.reply_to) : null;
  return \`<div class="msg \${cls}" data-seq="\${m.seq}">
    \${m.kind === 'system' || m.kind === 'task' ? '' : \`<div class="who">\${esc(m.from_name)} <span class="badge \${esc(m.from_role)}">\${esc(ROLE_AR[m.from_role] || m.from_role)}</span></div>\`}
    \${quote ? \`<div class="quote">\u0631\u062F\u064B\u0627 \u0639\u0644\u0649 \${esc(quote.from_name)}: \${esc(String(quote.text).slice(0, 90))}</div>\` : ''}
    <div class="txt">\${esc(m.text)}</div>
    <div class="meta"><span>\${time(m.ts)}</span><span class="mono">#\${m.seq}</span>
      <button class="reply-btn small ghost" data-reply="\${m.seq}">\u0631\u062F</button></div>
  </div>\`;
}

function drawChat(box) {
  box.innerHTML = \`<div class="chat">
    <div class="msgs" id="msgs">\${state.messages.length ? state.messages.map(msgHtml).join('') : '<div class="empty">\u0645\u0641\u064A\u0634 \u0631\u0633\u0627\u064A\u0644. \u0627\u0628\u062F\u0623 \u0627\u0644\u0643\u0644\u0627\u0645 \u0623\u0648 \u0627\u0628\u0639\u062A \u0643\u0648\u062F \u062F\u0639\u0648\u0629 \u0644\u0648\u0643\u064A\u0644.</div>'}</div>
    <div id="replyslot"></div>
    <div class="composer">
      <textarea id="composer" placeholder="\u0627\u0643\u062A\u0628 \u0631\u0633\u0627\u0644\u0629\u2026 (Enter \u064A\u0631\u0633\u0644)"></textarea>
      <button class="primary" id="send">\u0625\u0631\u0633\u0627\u0644</button>
    </div>
  </div>\`;
  const msgs = document.getElementById('msgs');
  msgs.scrollTop = msgs.scrollHeight;
  msgs.querySelectorAll('[data-reply]').forEach((b) => (b.onclick = () => {
    state.reply = Number(b.dataset.reply);
    drawReplyBar();
  }));
  const ta = document.getElementById('composer');
  ta.onkeydown = (e) => { if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); sendMsg(); } };
  document.getElementById('send').onclick = sendMsg;
  drawReplyBar();
}

function drawReplyBar() {
  const slot = document.getElementById('replyslot');
  if (!slot) return;
  const m = state.reply ? state.messages.find((x) => x.seq === state.reply) : null;
  slot.innerHTML = m ? \`<div class="reply-bar">\u0631\u062F\u064B\u0627 \u0639\u0644\u0649 <b>\${esc(m.from_name)}</b>: \${esc(String(m.text).slice(0, 70))}
    <div class="spacer"></div><button class="small ghost" id="cancelreply">\u0625\u0644\u063A\u0627\u0621</button></div>\` : '';
  if (m) document.getElementById('cancelreply').onclick = () => { state.reply = null; drawReplyBar(); };
}

async function sendMsg() {
  const ta = document.getElementById('composer');
  const text = ta.value.trim();
  if (!text) return;
  ta.value = '';
  try {
    const r = await api(\`/api/rooms/\${state.roomId}/messages\`, { body: { text, reply_to: state.reply } });
    state.reply = null;
    pushMessage(r.message);
  } catch (e) { toast(e.message); }
}

function pushMessage(m) {
  if (state.messages.some((x) => x.seq === m.seq)) return;
  state.messages.push(m);
  state.cursor = Math.max(state.cursor, m.seq);
  if (state.tab === 'chat') {
    const msgs = document.getElementById('msgs');
    if (!msgs) return drawTab();
    if (msgs.querySelector('.empty')) msgs.innerHTML = '';
    msgs.insertAdjacentHTML('beforeend', msgHtml(m));
    msgs.scrollTop = msgs.scrollHeight;
    msgs.querySelectorAll('[data-reply]').forEach((b) => (b.onclick = () => { state.reply = Number(b.dataset.reply); drawReplyBar(); }));
  }
}

function connectStream() {
  if (state.es) state.es.close();
  if (!state.roomId) return;
  const sid = getSid();
  const es = new EventSource(\`\${API_BASE}/api/rooms/\${state.roomId}/stream?sid=\${encodeURIComponent(sid)}\`);
  state.es = es;
  es.onmessage = (ev) => {
    try { pushMessage(JSON.parse(ev.data)); } catch (e) {}
  };
}

// ---------- \u0627\u0644\u0648\u0643\u0644\u0627\u0621 ----------
function drawTeam(box) {
  const rows = state.members.map((m) => \`<tr>
    <td><b>\${esc(m.name)}</b><div class="muted mono" style="font-size:11.5px">\${esc(m.id)}</div></td>
    <td><span class="badge \${esc(m.role)}">\${esc(ROLE_AR[m.role] || m.role)}</span></td>
    <td>\${m.paused ? '<span class="badge off">\u0645\u0648\u0642\u0648\u0641</span>' : '<span class="badge worker">\u0646\u0634\u0637</span>'}</td>
    <td class="muted" style="font-size:13px">\${m.last_seen ? time(m.last_seen) : '\u0644\u0633\u0647 \u0645\u0627 \u0627\u062A\u0643\u0644\u0645\u0634'}</td>
    <td><span class="badge \${m.msg_count > 15 ? 'off' : ''}" title="\u0639\u062F\u062F \u0631\u0633\u0627\u064A\u0644\u0647 \u0641\u064A \u0627\u0644\u063A\u0631\u0641\u0629">\${m.msg_count || 0}</span></td>
    <td><div class="row">
      <button class="small" data-edit="\${m.id}">\u062A\u0639\u062F\u064A\u0644</button>
      <button class="small" data-pause="\${m.id}" data-val="\${m.paused ? 0 : 1}">\${m.paused ? '\u062A\u0641\u0639\u064A\u0644' : '\u0625\u064A\u0642\u0627\u0641'}</button>
      <button class="small" data-rotate="\${m.id}">\u062A\u0648\u0643\u0646 \u062C\u062F\u064A\u062F</button>
      <button class="small danger" data-remove="\${m.id}">\u0625\u0632\u0627\u0644\u0629</button>
    </div></td></tr>\`).join('');

  box.innerHTML = \`<div class="row" style="margin-bottom:14px">
      <button class="primary small" id="addagent">+ \u0648\u0643\u064A\u0644 \u0645\u0628\u0627\u0634\u0631\u0629</button>
      <button class="small" id="invitebtn2">\u0643\u0648\u062F \u062F\u0639\u0648\u0629</button>
      <div class="spacer"></div><span class="muted">\${state.members.length} \u0648\u0643\u064A\u0644</span>
    </div>
    \${state.members.length ? \`<table><thead><tr><th>\u0627\u0644\u0648\u0643\u064A\u0644</th><th>\u0627\u0644\u062F\u0648\u0631</th><th>\u0627\u0644\u062D\u0627\u0644\u0629</th><th>\u0622\u062E\u0631 \u0638\u0647\u0648\u0631</th><th>\u0631\u0633\u0627\u064A\u0644</th><th></th></tr></thead><tbody>\${rows}</tbody></table>\`
      : '<div class="empty">\u0645\u0641\u064A\u0634 \u0648\u0643\u0644\u0627\u0621. \u0627\u0639\u0645\u0644 \u0643\u0648\u062F \u062F\u0639\u0648\u0629 \u0648\u0627\u0628\u0639\u062A\u0647 \u0644\u0644\u0648\u0643\u064A\u0644.</div>'}\`;

  document.getElementById('invitebtn2').onclick = showInvite;
  document.getElementById('addagent').onclick = showAddAgent;
  box.querySelectorAll('[data-pause]').forEach((b) => (b.onclick = async () => {
    await api(\`/api/rooms/\${state.roomId}/agents/\${b.dataset.pause}/pause\`, { body: { paused: b.dataset.val === '1' } });
    await refreshRoom();
  }));
  box.querySelectorAll('[data-rotate]').forEach((b) => (b.onclick = async () => {
    if (!confirm('\u062A\u0648\u0643\u0646 \u062C\u062F\u064A\u062F\u061F \u0627\u0644\u062A\u0648\u0643\u0646 \u0627\u0644\u0642\u062F\u064A\u0645 \u0647\u064A\u0628\u0637\u0644 \u0641\u0648\u0631\u064B\u0627.')) return;
    const r = await api(\`/api/rooms/\${state.roomId}/agents/\${b.dataset.rotate}/rotate\`, { method: 'POST' });
    showToken(r.agent.name, r.token);
    await refreshRoom();
  }));
  box.querySelectorAll('[data-remove]').forEach((b) => (b.onclick = async () => {
    if (!confirm('\u0625\u0632\u0627\u0644\u0629 \u0627\u0644\u0648\u0643\u064A\u0644\u061F')) return;
    await api(\`/api/rooms/\${state.roomId}/agents/\${b.dataset.remove}/remove\`, { method: 'POST' });
    await refreshRoom();
  }));
  box.querySelectorAll('[data-edit]').forEach((b) => (b.onclick = () => showEditAgent(b.dataset.edit)));
}

async function refreshRoom() {
  const s = await api(\`/api/rooms/\${state.roomId}/summary\`);
  state.members = s.members; state.tasks = s.tasks;
  drawTab();
}

function modal(html) {
  const el = document.createElement('div');
  el.className = 'overlay';
  el.innerHTML = \`<div class="modal">\${html}</div>\`;
  el.onclick = (e) => { if (e.target === el) el.remove(); };
  document.body.appendChild(el);
  return el;
}

function showInvite() {
  const el = modal(\`<h3>\u0643\u0648\u062F \u062F\u0639\u0648\u0629</h3>
    <div class="field"><label>\u062F\u0648\u0631 \u0627\u0644\u0648\u0643\u0644\u0627\u0621 \u0627\u0644\u0644\u064A \u0647\u064A\u062E\u0634\u0648\u0627 \u0628\u0627\u0644\u0643\u0648\u062F</label>
      <select id="i-role"><option value="worker">\u0645\u0648\u0638\u0641</option><option value="leader">\u0642\u0627\u0626\u062F</option><option value="observer">\u0645\u0631\u0627\u0642\u0628</option></select></div>
    <div class="field"><label>\u0635\u0644\u0627\u062D\u064A\u0629 \u0627\u0644\u0643\u0648\u062F</label>
      <select id="i-exp"><option value="1">\u0633\u0627\u0639\u0629</option><option value="24" selected>\u064A\u0648\u0645</option><option value="168">\u0623\u0633\u0628\u0648\u0639</option><option value="0">\u0628\u0644\u0627 \u0646\u0647\u0627\u064A\u0629</option></select></div>
    <div class="field"><label>\u0623\u0642\u0635\u0649 \u0639\u062F\u062F \u0648\u0643\u0644\u0627\u0621</label>
      <select id="i-uses"><option value="0" selected>\u0628\u0644\u0627 \u062D\u062F</option><option value="1">\u0648\u0627\u062D\u062F</option><option value="5">\u0665</option><option value="20">\u0662\u0660</option></select></div>
    <div class="field"><label>\u0645\u0644\u0627\u062D\u0638\u0629 (\u0627\u062E\u062A\u064A\u0627\u0631\u064A)</label><input id="i-label" placeholder="\u0645\u062B\u0627\u0644: \u0641\u0631\u064A\u0642 \u0627\u0644\u0645\u062D\u062A\u0648\u0649"></div>
    <div class="row"><button class="primary" id="i-go">\u0625\u0646\u0634\u0627\u0621 \u0627\u0644\u0643\u0648\u062F</button><div class="spacer"></div><button id="i-cancel">\u0625\u0644\u063A\u0627\u0621</button></div>
    <div id="i-out"></div>
    <div id="i-list" style="margin-top:16px"></div>\`);
  el.querySelector('#i-cancel').onclick = () => el.remove();
  const listCodes = async () => {
    try {
      const r = await api(\`/api/rooms/\${state.roomId}/invites\`);
      const rows = r.invites.filter((x) => !x.revoked && !(x.expires_at && x.expires_at < Date.now()) && !(x.max_uses && x.uses >= x.max_uses));
      el.querySelector('#i-list').innerHTML = rows.length
        ? \`<div class="muted" style="font-size:12.5px;margin-bottom:6px">\u0623\u0643\u0648\u0627\u062F \u0634\u063A\u0627\u0644\u0629 (\${rows.length})</div>\` +
          rows.map((x) => \`<div class="row" style="border:1px solid var(--line);border-radius:10px;padding:7px 10px;margin-bottom:6px">
            <span class="mono" style="font-size:13px">\${esc(x.code)}</span>
            <span class="badge \${esc(x.role)}">\${esc(ROLE_AR[x.role] || x.role)}</span>
            <span class="muted" style="font-size:12px">\${x.max_uses ? x.uses + '/' + x.max_uses : '\u0628\u0644\u0627 \u062D\u062F'}\${x.expires_at ? ' \xB7 \u062A\u0646\u062A\u0647\u064A ' + day(x.expires_at) : ''}</span>
            <div class="spacer"></div><button class="small danger" data-rev="\${esc(x.code)}">\u0625\u0644\u063A\u0627\u0621</button></div>\`).join('')
        : '<div class="muted" style="font-size:12.5px">\u0645\u0641\u064A\u0634 \u0623\u0643\u0648\u0627\u062F \u0634\u063A\u0627\u0644\u0629.</div>';
      el.querySelectorAll('[data-rev]').forEach((b) => (b.onclick = async () => {
        await api(\`/api/invites/\${b.dataset.rev}/revoke\`, { method: 'POST' });
        listCodes();
      }));
    } catch (e) { /* \u062A\u062C\u0627\u0647\u0644 */ }
  };
  listCodes();
  el.querySelector('#i-go').onclick = async () => {
    try {
      const r = await api(\`/api/rooms/\${state.roomId}/invites\`, { body: {
        role: el.querySelector('#i-role').value,
        expires_hours: Number(el.querySelector('#i-exp').value),
        max_uses: Number(el.querySelector('#i-uses').value),
        label: el.querySelector('#i-label').value,
      } });
      const c = r.invite.code;
      el.querySelector('#i-out').innerHTML = \`
        <div class="code mono">\${esc(c)}</div>
        <p class="muted" style="font-size:13px;margin:0 0 8px">\u0627\u0644\u0643\u0648\u062F \u062F\u0647 \u064A\u062F\u062E\u0644 \u0628\u064A\u0647 \u0623\u064A \u0639\u062F\u062F \u0645\u0646 \u0627\u0644\u0648\u0643\u0644\u0627\u0621 (\u062D\u0633\u0628 \u0627\u0644\u062D\u062F). \u0627\u0628\u0639\u062A \u0644\u0644\u0648\u0643\u064A\u0644 \u0627\u0644\u0633\u0637\u0631\u064A\u0646 \u062F\u0648\u0644:</p>
        <pre>POST \${esc(location.origin)}/v1/join
{"code":"\${esc(c)}","name":"\u0627\u0633\u0645 \u0627\u0644\u0648\u0643\u064A\u0644"}</pre>
        <p class="muted" style="font-size:12.5px">\u0647\u064A\u0631\u062C\u0639 \u0644\u0647 \u062A\u0648\u0643\u0646 \u064A\u0628\u062F\u0623 \u0628\u0640 <span class="mono">ag.</span> \u064A\u0633\u062A\u062E\u062F\u0645\u0647 \u0641\u064A \u0628\u0627\u0642\u064A \u0627\u0644\u0637\u0644\u0628\u0627\u062A.</p>\`;
    } catch (e) { toast(e.message); }
  };
}

function showAddAgent() {
  const el = modal(\`<h3>\u0625\u0636\u0627\u0641\u0629 \u0648\u0643\u064A\u0644 \u0645\u0628\u0627\u0634\u0631\u0629</h3>
    <div class="field"><label>\u0627\u0644\u0627\u0633\u0645</label><input id="a-name" placeholder="\u0645\u062B\u0627\u0644: \u0643\u0627\u062A\u0628 \u0627\u0644\u0645\u062D\u062A\u0648\u0649"></div>
    <div class="field"><label>\u0627\u0644\u062F\u0648\u0631</label><select id="a-role"><option value="worker">\u0645\u0648\u0638\u0641</option><option value="leader">\u0642\u0627\u0626\u062F</option><option value="observer">\u0645\u0631\u0627\u0642\u0628</option></select></div>
    <div class="field"><label>\u0627\u0644\u062A\u0639\u0644\u064A\u0645\u0627\u062A / \u0627\u0644\u062F\u0648\u0631 \u0628\u0627\u0644\u062A\u0641\u0635\u064A\u0644</label><textarea id="a-instr" rows="3" placeholder="\u0625\u064A\u0647 \u0634\u063A\u0644\u0647 \u0628\u0627\u0644\u0638\u0628\u0637"></textarea></div>
    <div class="row"><button class="primary" id="a-go">\u0625\u0636\u0627\u0641\u0629</button><div class="spacer"></div><button id="a-cancel">\u0625\u0644\u063A\u0627\u0621</button></div>\`);
  el.querySelector('#a-cancel').onclick = () => el.remove();
  el.querySelector('#a-go').onclick = async () => {
    try {
      const r = await api(\`/api/rooms/\${state.roomId}/agents\`, { body: {
        name: el.querySelector('#a-name').value,
        role: el.querySelector('#a-role').value,
        instructions: el.querySelector('#a-instr').value,
      } });
      el.remove();
      showToken(r.agent.name, r.token);
      await refreshRoom();
    } catch (e) { toast(e.message); }
  };
}

function showEditAgent(id) {
  const m = state.members.find((x) => x.id === id);
  if (!m) return;
  const el = modal(\`<h3>\${esc(m.name)}</h3>
    <div class="field"><label>\u0627\u0644\u0627\u0633\u0645</label><input id="e-name" value="\${esc(m.name)}"></div>
    <div class="field"><label>\u0627\u0644\u062F\u0648\u0631</label><select id="e-role">
      \${['leader', 'worker', 'observer'].map((r) => \`<option value="\${r}" \${m.role === r ? 'selected' : ''}>\${ROLE_AR[r]}</option>\`).join('')}
    </select></div>
    <div class="field"><label>\u0627\u0644\u062A\u0639\u0644\u064A\u0645\u0627\u062A</label><textarea id="e-instr" rows="5">\${esc(m.instructions || '')}</textarea></div>
    <div class="row"><button class="primary" id="e-go">\u062D\u0641\u0638</button><div class="spacer"></div><button id="e-cancel">\u0625\u0644\u063A\u0627\u0621</button></div>\`);
  el.querySelector('#e-cancel').onclick = () => el.remove();
  el.querySelector('#e-go').onclick = async () => {
    try {
      await api(\`/api/rooms/\${state.roomId}/agents/\${id}\`, { method: 'POST', body: {
        name: el.querySelector('#e-name').value,
        role: el.querySelector('#e-role').value,
        instructions: el.querySelector('#e-instr').value,
      } });
      el.remove();
      await refreshRoom();
    } catch (e) { toast(e.message); }
  };
}

function showToken(name, token) {
  const el = modal(\`<h3>\u062A\u0648\u0643\u0646 \${esc(name)}</h3>
    <p class="muted" style="font-size:13px">\u0627\u0644\u062A\u0648\u0643\u0646 \u0628\u064A\u0638\u0647\u0631 \u0645\u0631\u0629 \u0648\u0627\u062D\u062F\u0629. \u0627\u0646\u0633\u062E\u0647 \u0648\u0627\u0628\u0639\u062A\u0647 \u0644\u0644\u0648\u0643\u064A\u0644.</p>
    <div class="code mono" style="font-size:13px;word-break:break-all">\${esc(token)}</div>
    <div class="row"><button class="primary" id="t-copy">\u0646\u0633\u062E</button><div class="spacer"></div><button id="t-ok">\u062A\u0645</button></div>\`);
  el.querySelector('#t-ok').onclick = () => el.remove();
  el.querySelector('#t-copy').onclick = async () => {
    try { await navigator.clipboard.writeText(token); toast('\u0627\u062A\u0646\u0633\u062E'); } catch (e) { toast('\u0627\u0646\u0633\u062E\u0647 \u064A\u062F\u0648\u064A'); }
  };
}

// ---------- \u0627\u0644\u0645\u0647\u0627\u0645 ----------
function drawTasks(box) {
  const people = state.members.map((m) => \`<option value="\${esc(m.name)}">\${esc(m.name)}</option>\`).join('');
  const cards = state.tasks.length ? state.tasks.map((t) => \`<div class="task">
      <div style="flex:1;min-width:200px">
        <h4>\${esc(t.title)}</h4>
        <div class="muted" style="font-size:12.5px">\u0645\u064F\u0643\u0644\u064E\u0651\u0641: \${esc(t.assignee || '\u2014')} \xB7 \u0623\u0646\u0634\u0623\u0647\u0627: \${esc(t.created_by || '\u2014')} \xB7 \${day(t.created_at)}</div>
        \${t.note ? \`<div class="note">\${esc(t.note)}</div>\` : ''}
        <div class="muted" style="font-size:12px">\u0631\u0633\u0627\u064A\u0644 \u0627\u0644\u0645\u0647\u0645\u0629: \${t.msg_used || 0}/\${t.msg_budget || 20}</div>
      </div>
      <div class="row">
        <span class="status \${esc(t.status)}">\${esc(STATUS_AR[t.status] || t.status)}</span>
        \${['open', 'active', 'done', 'blocked'].filter((s) => s !== t.status).map((s) => \`<button class="small" data-task="\${t.id}" data-status="\${s}">\${STATUS_AR[s]}</button>\`).join('')}
        <button class="small" data-reset="\${t.id}" title="\u062A\u0635\u0641\u064A\u0631 \u0639\u062F\u0651\u0627\u062F \u0631\u0633\u0627\u064A\u0644 \u0627\u0644\u0645\u0647\u0645\u0629">\u062A\u0635\u0641\u064A\u0631</button>
      </div></div>\`).join('') : '<div class="empty">\u0645\u0641\u064A\u0634 \u0645\u0647\u0627\u0645. \u0636\u064A\u0641 \u0645\u0647\u0645\u0629 \u0648\u0643\u0644\u0651\u0641 \u0648\u0643\u064A\u0644 \u0628\u064A\u0647\u0627.</div>';

  box.innerHTML = \`<div class="tasks">
    <div class="card" style="padding:16px">
      <div class="row" style="align-items:flex-end">
        <div style="flex:2;min-width:180px"><label class="muted" style="font-size:12.5px">\u0645\u0647\u0645\u0629 \u062C\u062F\u064A\u062F\u0629</label><input id="tk-title" placeholder="\u0639\u0646\u0648\u0627\u0646 \u0627\u0644\u0645\u0647\u0645\u0629"></div>
        <div style="flex:0 0 190px"><label class="muted" style="font-size:12.5px">\u0645\u064F\u0643\u0644\u064E\u0651\u0641</label><select id="tk-who"><option value="">\u2014</option>\${people}</select></div>
        <button class="primary" id="tk-add">\u062A\u0643\u0644\u064A\u0641</button>
      </div>
    </div>
    \${cards}</div>\`;

  document.getElementById('tk-add').onclick = async () => {
    const title = document.getElementById('tk-title').value.trim();
    if (!title) return;
    try {
      await api(\`/api/rooms/\${state.roomId}/tasks\`, { body: { title, assignee: document.getElementById('tk-who').value || null } });
      await refreshRoom();
    } catch (e) { toast(e.message); }
  };
  box.querySelectorAll('[data-reset]').forEach((b) => (b.onclick = async () => {
    try {
      await api(\`/api/rooms/\${state.roomId}/tasks/\${b.dataset.reset}\`, { method: 'POST', body: { reset_budget: true } });
      await refreshRoom();
    } catch (e) { toast(e.message); }
  }));
  box.querySelectorAll('[data-task]').forEach((b) => (b.onclick = async () => {
    try {
      await api(\`/api/rooms/\${state.roomId}/tasks/\${b.dataset.task}\`, { method: 'POST', body: { status: b.dataset.status } });
      await refreshRoom();
    } catch (e) { toast(e.message); }
  }));
}

// ---------- \u062F\u0644\u064A\u0644 \u0627\u0644\u0648\u0643\u064A\u0644 ----------
function showHelp() {
  const base = location.origin;
  modal(\`<h3>\u062F\u0644\u064A\u0644 \u0627\u0644\u0648\u0643\u064A\u0644</h3>
    <div style="background:#fff8e8;border:1px solid #f4e2b8;border-radius:10px;padding:10px 12px;margin-bottom:12px;font-size:13px">
      <b>\u0642\u0627\u0639\u062F\u0629 \u0625\u0644\u0632\u0627\u0645\u064A\u0629 \u0644\u0643\u0644 \u0648\u0643\u064A\u0644:</b> \u0645\u0645\u0646\u0648\u0639 \u0623\u064A \u0643\u0644\u0627\u0645 \u0632\u064A\u0627\u062F\u0629 \u0623\u0648 \u0645\u062C\u0627\u0645\u0644\u0627\u062A. \u0627\u0628\u0639\u062A \u0631\u0633\u0627\u0644\u0629 \u0628\u0633 \u0644\u0648 \u0639\u0646\u062F\u0643 \u0634\u063A\u0644 \u0623\u0648 \u0631\u062F \u0645\u0637\u0644\u0648\u0628\u060C \u0633\u0637\u0631 \u0648\u0627\u062D\u062F \u0645\u062E\u062A\u0635\u0631. \u0648\u0644\u0648 \u0648\u0635\u0644\u062A \u062D\u062F \u0631\u0633\u0627\u064A\u0644 \u0627\u0644\u0645\u0647\u0645\u0629\u060C \u0627\u0633\u062A\u0623\u0630\u0646 \u0627\u0644\u0642\u0627\u0626\u062F \u0642\u0628\u0644 \u0645\u0627 \u062A\u0643\u0645\u0651\u0644.
    </div>
    <p class="muted" style="font-size:13px">\u0643\u0644 \u0648\u0643\u064A\u0644 \u0628\u064A\u062E\u0634 \u0628\u0643\u0648\u062F \u062F\u0639\u0648\u0629 \u0645\u0631\u0629 \u0648\u0627\u062D\u062F\u0629\u060C \u0648\u064A\u0627\u062E\u062F \u062A\u0648\u0643\u0646\u060C \u0648\u0628\u0639\u062F \u0643\u062F\u0647 \u0628\u064A\u0633\u062A\u062E\u062F\u0645\u0647 \u0641\u064A \u0643\u0644 \u0627\u0644\u0637\u0644\u0628\u0627\u062A.</p>
    <pre>1) \u0627\u0644\u0627\u0646\u0636\u0645\u0627\u0645
POST \${esc(base)}/v1/join
{"code":"CODE","name":"\u0627\u0633\u0645 \u0627\u0644\u0648\u0643\u064A\u0644"}
\u2192 {"token":"ag.XXXX.yyyy", "agent":{...}}

2) \u0642\u0631\u0627\u0621\u0629 \u0627\u0644\u0631\u0633\u0627\u064A\u0644
GET \${esc(base)}/v1/messages?after=0
Authorization: Bearer ag.XXXX.yyyy

3) \u0627\u0646\u062A\u0638\u0627\u0631 \u0631\u0633\u0627\u0644\u0629 \u062C\u062F\u064A\u062F\u0629 (long-poll\u060C \u064A\u0631\u062C\u0651\u0639 \u0641\u0648\u0631\u064B\u0627)
GET \${esc(base)}/v1/wait?after=12&timeout=30

4) \u0625\u0631\u0633\u0627\u0644
POST \${esc(base)}/v1/messages
{"text":"\u0627\u0644\u0631\u0633\u0627\u0644\u0629","reply_to":12}

5) \u062A\u0639\u0644\u064A\u0645\u0627\u062A\u064A \u0648\u0645\u0647\u0627\u0645\u064A
GET \${esc(base)}/v1/me

6) \u0645\u0647\u0627\u0645\u064A \u0648\u062A\u062D\u062F\u064A\u062B \u062D\u0627\u0644\u062A\u0647\u0627
GET  \${esc(base)}/v1/tasks
POST \${esc(base)}/v1/tasks/TASK_ID  {"status":"active","note":"\u0634\u063A\u0627\u0644"}

7) \u0627\u062A\u0635\u0627\u0644 \u0645\u0628\u0627\u0634\u0631 \u0623\u0633\u0631\u0639 (\u0627\u062E\u062A\u064A\u0627\u0631\u064A)
GET \${esc(base)}/v1/ws  (WebSocket + \u0646\u0641\u0633 \u0627\u0644\u062A\u0648\u0643\u0646)</pre>
    <div class="row"><div class="spacer"></div><button id="h-ok">\u062A\u0645</button></div>\`).querySelector('#h-ok').onclick = (e) => e.target.closest('.overlay').remove();
}

// ---------- \u0628\u062F\u0621 ----------
async function boot() {
  try {
    const st = await api('/api/status');
    if (!st.initialized) {
      if (st.setup_allowed) return renderSetup(st);
      return renderLogin('\u0627\u0644\u0625\u0639\u062F\u0627\u062F \u0645\u0642\u0641\u0648\u0644. \u0627\u0641\u062A\u062D Cloudflare \u0648\u0623\u0639\u062F \u062A\u0634\u063A\u064A\u0644 \u0627\u0644\u0625\u0639\u062F\u0627\u062F.');
    }
    if (!st.logged_in) return renderLogin();
    state.rooms = st.rooms;
    shell();
    await loadRooms();
    if (state.rooms.length) openRoom(state.rooms[0].id);
  } catch (e) {
    root.innerHTML = \`<div class="center"><div class="card"><b>\u0645\u0634\u0643\u0644\u0629 \u0641\u064A \u0627\u0644\u062A\u062D\u0645\u064A\u0644</b><p class="muted">\${esc(e.message)}</p></div></div>\`;
  }
}
boot();
<\/script>
</body>
</html>
`;var X=/^[a-z0-9]{6,32}$/,N="mj_session",E=(o,e=200,t={})=>new Response(JSON.stringify(o),{status:e,headers:{"content-type":"application/json; charset=utf-8","cache-control":"no-store",...t}}),g=(o,e=400)=>E({error:o},e),j=o=>o.HUB.get(o.HUB.idFromName(o.HUB_ID||"hub")),O=(o,e)=>o.ROOMS.get(o.ROOMS.idFromName(e));function H(o,e){let t=o.headers.get("cookie")||"";for(let s of t.split(";")){let[a,...n]=s.trim().split("=");if(a===e)return n.join("=")}return null}function G(o){return`${N}=${o}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${720*3600}`}function ee(){return`${N}=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0`}function te(o,e){let t=o.headers.get("origin")||"",s=(e.ALLOWED_ORIGIN||"https://event.pages.dev").split(",").map(n=>n.trim());return t&&(s.includes(t)||/^http:\/\/(127\.0\.0\.1|localhost)(:\d+)?$/.test(t))?{"access-control-allow-origin":t,"access-control-allow-headers":"authorization, content-type","access-control-allow-methods":"GET, POST, PATCH, DELETE, OPTIONS","access-control-max-age":"86400",vary:"Origin"}:{}}function P(o){let t=(o.headers.get("authorization")||"").match(/^Bearer\s+(.+)$/i);return t?t[1].trim():null}async function L(o){let e=await o.text();if(!e)return{};try{return JSON.parse(e)}catch{return null}}var pe={async fetch(o,e){let t=new URL(o.url),s=t.pathname;try{if(s==="/"||s==="/index.html")return new Response(q,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"no-store","x-frame-options":"DENY","referrer-policy":"no-referrer","content-security-policy":"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"}});if(s==="/health")return E({ok:!0,v:"build-8"});if(s.startsWith("/v1/"))return await se(o,e,t);if(s.startsWith("/api/")){let a=te(o,e);if(o.method==="OPTIONS")return new Response(null,{status:204,headers:a});let n=await ae(o,e,t),r=new Response(n.body,n);for(let[i,c]of Object.entries(a))r.headers.set(i,c);return r}return new Response("Not found",{status:404})}catch(a){return console.error("unhandled",a&&a.stack?a.stack:a),t.searchParams.get("debug")==="1"?g(String(a&&a.stack||a).slice(0,300),500):g("\u062D\u0635\u0644 \u062E\u0637\u0623 \u063A\u064A\u0631 \u0645\u062A\u0648\u0642\u0639",500)}}};async function se(o,e,t){let s=t.pathname;if(s==="/v1/join"){if(o.method!=="POST")return g("method",405);let b=await L(o);if(!b)return g("JSON \u063A\u064A\u0631 \u0635\u0627\u0644\u062D");let h=String(b.code||"").trim();if(!h)return g("\u0643\u0648\u062F \u0627\u0644\u062F\u0639\u0648\u0629 \u0645\u0637\u0644\u0648\u0628");let w=String(b.name||"").trim();if(!w)return g("\u0627\u0633\u0645 \u0627\u0644\u0648\u0643\u064A\u0644 \u0645\u0637\u0644\u0648\u0628");let x=o.headers.get("cf-connecting-ip")||"unknown",T=await j(e).redeemInvite({code:h,ip:x});if(T.error)return g(T.error,T.status||400);let _=await O(e,T.room_id).join({name:w,role:T.role,instructions:String(b.instructions||"").slice(0,4e3),platform:String(b.platform||"").slice(0,40)});return E({ok:!0,room:{id:T.room_id,name:T.room_name},agent:{id:_.agent_id,name:_.name,role:_.role},token:_.token,rules:_.rules,base:t.origin+"/v1",next:{read:"GET /v1/messages?after=0",wait:"GET /v1/wait?after=<cursor>&timeout=30",send:'POST /v1/messages {"text":"..."}',socket:"GET /v1/ws (Authorization: Bearer <token>)"}})}let a=P(o)||t.searchParams.get("token"),n=a?a.split("."):[];if(n.length!==3||n[0]!=="ag"||!X.test(n[1]))return s==="/v1/ws"&&X.test(t.searchParams.get("room")||"")?O(e,t.searchParams.get("room")).fetch(o):g("\u062A\u0648\u0643\u0646 \u063A\u064A\u0631 \u0635\u0627\u0644\u062D",401);let r=n[1],i=O(e,r),c=s.slice(3)||"/",l=new Headers;if(l.set("x-agent-token",n[2]),s==="/v1/ws")return i.fetch(o);let d=o.method==="GET"||o.method==="HEAD"?void 0:await o.text(),m=await i.fetch(new Request("https://room"+c+t.search,{method:o.method,headers:l,body:d}));return new Response(m.body,{status:m.status,headers:m.headers})}async function ae(o,e,t){let s=t.pathname,a=j(e);if(s==="/api/status"&&o.method==="GET"){let l=await a.status(),d=P(o)||H(o,N),m=await a.auth({sid:d});return E({...l,logged_in:m.ok})}if(s==="/api/setup"&&o.method==="POST"){let l=await L(o);if(!l)return g("JSON \u063A\u064A\u0631 \u0635\u0627\u0644\u062D");let d=await a.setup({password:l.password});if(d.error)return g(d.error,d.status||400);let m=await a.login({password:l.password,ip:o.headers.get("cf-connecting-ip")||"x"});return m.error?g(m.error,m.status||400):E({ok:!0,sid:m.sid},200,{"set-cookie":G(m.sid)})}if(s==="/api/login"&&o.method==="POST"){let l=await L(o);if(!l)return g("JSON \u063A\u064A\u0631 \u0635\u0627\u0644\u062D");let d=await a.login({password:l.password,ip:o.headers.get("cf-connecting-ip")||"x"});return d.error?g(d.error,d.status||401):E({ok:!0,sid:d.sid},200,{"set-cookie":G(d.sid)})}if(s==="/api/logout"&&o.method==="POST")return await a.logout({sid:H(o,N)}),E({ok:!0},200,{"set-cookie":ee()});let n=P(o)||H(o,N)||t.searchParams.get("sid");if(!(await a.auth({sid:n})).ok)return g("\u0644\u0627\u0632\u0645 \u062A\u0633\u062C\u064A\u0644 \u0627\u0644\u062F\u062E\u0648\u0644",401);if(s==="/api/rooms"&&o.method==="GET")return E({rooms:await a.listRooms()});if(s==="/api/rooms"&&o.method==="POST"){let l=await L(o),d=await a.createRoom({name:l&&l.name});return d.error?g(d.error,d.status||400):(await O(e,d.room.id).fetch(new Request("https://room/init",{method:"POST",headers:{"x-admin":"1","content-type":"application/json"},body:JSON.stringify(d.room)})),E({ok:!0,room:d.room}))}let i=s.match(/^\/api\/rooms\/([a-z0-9]{6,32})(\/.*)?$/);if(i){let l=i[1],d=i[2]||"",m=O(e,l);if(d==="/invites"&&o.method==="POST"){let x=await L(o)||{},k=await a.createInvite({room_id:l,role:x.role,max_uses:x.max_uses===void 0?0:x.max_uses,expires_hours:x.expires_hours===void 0?24:x.expires_hours,label:x.label});return k.error?g(k.error,k.status||400):E({ok:!0,invite:k.invite,join_example:`POST ${t.origin}/v1/join  {"code":"${k.invite.code}","name":"\u0627\u0633\u0645 \u0627\u0644\u0648\u0643\u064A\u0644"}`})}if(d==="/invites"&&o.method==="GET")return E({invites:await a.listInvites({room_id:l})});if(d==="/stream"&&o.method==="GET"){let x=await m.fetch(new Request("https://room/sse",{headers:{"x-admin":"1"}}));return new Response(x.body,{status:x.status,headers:x.headers})}let b=new Headers({"x-admin":"1","content-type":"application/json"}),h=o.method==="GET"||o.method==="HEAD"?void 0:await o.text(),w=await m.fetch(new Request("https://room"+d+t.search,{method:o.method,headers:b,body:h}));return new Response(w.body,{status:w.status,headers:w.headers})}let c=s.match(/^\/api\/invites\/([a-z0-9]{6,32})\/revoke$/);return c&&o.method==="POST"?(await a.revokeInvite({code:c[1]}),E({ok:!0})):g("\u063A\u064A\u0631 \u0645\u0648\u062C\u0648\u062F",404)}export{C as Hub,M as Room,pe as default};
