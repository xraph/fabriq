/* Hills of woven cloth. The height field is shared by both stages: the vertex
   shader lifts the mesh with it, the fragment shader reads its slope. */
const field = `
uniform float T;uniform float S;uniform float M;uniform float W;
float hs(vec2 p){p=fract(p*vec2(123.34,456.21));p+=dot(p,p+45.32);return fract(p.x*p.y);}
float ns(vec2 p){vec2 i=floor(p),f=fract(p);f=f*f*(3.-2.*f);return mix(mix(hs(i),hs(i+vec2(1,0)),f.x),mix(hs(i+vec2(0,1)),hs(i+vec2(1,1)),f.x),f.y);}
float sm(float a,float b,float k){float d=max(k-abs(a-b),0.)/k;return max(a,b)+d*d*k*.25;}
float dome(vec2 p,vec2 c,vec2 r,float a,float h){p-=c;float s=sin(a),o=cos(a);p=mat2(o,-s,s,o)*p/r;return h*exp(-dot(p,p));}
float H(vec2 p){p.x*=W;
 vec2 q=p+vec2(ns(p*.22+S)*1.6,ns(p*.2+7.+S)*1.6)-.8;
 float h=dome(q,vec2(6.4,-10.),vec2(4.6,3.4),.25,4.7);
 h=sm(h,dome(q,vec2(-7.4,-8.6),vec2(5.2,3.),-.3,3.1),.35);
 h=sm(h,dome(q,vec2(-1.2,-15.),vec2(6.4,3.6),.1,4.1),.35);
 h=sm(h,dome(q,vec2(13.,-15.),vec2(5.,4.),0.,3.6),.35);
 h=sm(h,dome(q,vec2(3.2,-4.2),vec2(4.4,1.9),.32,1.75),.3);
 h=sm(h,dome(q,vec2(-4.6,-3.),vec2(4.2,1.7),-.22,1.5),.3);
 h=sm(h,dome(q,vec2(9.4,-3.4),vec2(3.4,2.),-.3,1.9),.3);
 float w=q.x*.9+q.y*.45+ns(q*.55)*2.6;
 float fs=sin(w*1.15+T*.16);float fold=1.03-sqrt(fs*fs+.012);
 h+=fold*fold*.2*(.4+ns(q*.4+3.));
 h+=.07*sin(w*3.1-T*.42+ns(q*1.1)*3.)*ns(q*.7+9.);
 return h*M;}
vec2 top(vec2 p){p.x*=W;vec2 q=p+vec2(ns(p*.22+S)*1.6,ns(p*.2+7.+S)*1.6)-.8;float d[7];d[0]=dome(q,vec2(6.4,-10.),vec2(4.6,3.4),.25,4.7);d[1]=dome(q,vec2(-7.4,-8.6),vec2(5.2,3.),-.3,3.1);d[2]=dome(q,vec2(-1.2,-15.),vec2(6.4,3.6),.1,4.1);d[3]=dome(q,vec2(13.,-15.),vec2(5.,4.),0.,3.6);d[4]=dome(q,vec2(3.2,-4.2),vec2(4.4,1.9),.32,1.75);d[5]=dome(q,vec2(-4.6,-3.),vec2(4.2,1.7),-.22,1.5);d[6]=dome(q,vec2(9.4,-3.4),vec2(3.4,2.),-.3,1.9);
 float a=-1.,b=-1.;int k=0;for(int i=0;i<7;i++){if(d[i]>a){b=a;a=d[i];k=i;}else b=max(b,d[i]);}return vec2(float(k),a-b);}`;

export const vertexShader = `#version 300 es
precision highp float;in vec2 a;out vec3 P;out vec2 Q;uniform vec4 C;uniform vec4 L;uniform float A;${field}
void main(){float z=mix(4.2,-40.,pow(a.y,1.6)),x=(a.x-.5)*(18.+abs(z-4.2)*2.3)+C.x;P=vec3(x,H(vec2(x,z)),z);
 vec3 l=normalize(vec3(.74,.42,-.12));float sh=1.;for(int i=1;i<13;i++){float s=float(i)*float(i)*.045;vec3 q=P+l*s;sh=min(sh,1.-clamp((H(q.xz)-q.y)*1.5/(.25+s*.22),0.,1.));}
 float big=(H(P.xz+vec2(.7,0))+H(P.xz-vec2(.7,0))+H(P.xz+vec2(0,.7))+H(P.xz-vec2(0,.7)))*.25-P.y;Q=vec2(sh,clamp(1.-big*1.5,.25,1.15));
 vec3 f=normalize(L.xyz-C.xyz),r=normalize(cross(f,vec3(0,1,0))),u=cross(r,f),d=P-C.xyz;float w=dot(d,f);
 gl_Position=vec4(dot(d,r)*L.w/A,dot(d,u)*L.w,w*1.004-.2,w);}`;

export const fragmentShader = `#version 300 es
precision highp float;in vec3 P;in vec2 Q;out vec4 O;uniform vec4 C;uniform vec4 L;uniform float A;uniform vec3 K[14];uniform float U;${field}
void main(){
 float e=.03,h=H(P.xz);vec3 n=normalize(vec3(h-H(P.xz+vec2(e,0)),e,h-H(P.xz+vec2(0,e))));
 vec3 v=normalize(C.xyz-P);float dist=length(C.xyz-P);
 /* threads */
 vec2 g=vec2(P.x+P.z*.12,P.z-P.x*.12+h*.9)*23.;vec2 fw=fwidth(g);float lod=1.-smoothstep(.22,.75,max(fw.x,fw.y));
 vec2 c=floor(g),f=fract(g)-.5;float over=step(2.,mod(c.x+c.y,4.));
 float ac=mix(f.x,f.y,over),al=mix(f.y,f.x,over);float prof=sqrt(max(0.,1.-ac*ac*3.4));
 float ply=.5+.5*sin((al*2.+ac*3.2)*6.283);
 vec3 tn=mix(vec3(ac*1.7,0,al*.5),vec3(al*.5,0,ac*1.7),over);
 n=normalize(n+tn*.55*lod);
 float thread=mix(.8,mix(.42,1.06,prof)*mix(.86,1.05,ply),lod);
 /* light */
 vec3 l=normalize(vec3(.74,.42,-.12));float nl=dot(n,l);
 float sh=Q.x,ao=Q.y;
 float dif=smoothstep(-.12,.95,nl)*sh;
 /* cloth: shade, body, light, sun; broad woven stripes */
 vec2 tp=top(P.xz);int id=int(tp.x+.5);int m=id==0?0:id==1?1:id==2?2:id==3?1:id==4?1:id==5?0:2;
 vec3 k0=K[m*4],k1=K[m*4+1],k2=K[m*4+2],k3=K[m*4+3];
 float sg=m==1?g.x:g.y;float stripe=m==0?smoothstep(.80,.88,sin(sg*.16))+smoothstep(.95,.97,sin(sg*.16+1.2)):m==1?smoothstep(.93,.95,sin(sg*.11)):step(.5,fract(sg/14.))*.55;
 float tone=ns(P.xz*.16+S*3.);
 vec3 body=mix(k1,mix(k1,k2,.35),tone);body=mix(body,k3,min(stripe,1.)*.62);
 vec3 col=mix(mix(k0,body*.4,.45),body,smoothstep(0.,.55,dif));col=mix(col,mix(k2,k3,min(stripe,1.)*.5),smoothstep(.5,1.05,dif)*.72);
 col=mix(k0*.5,col,ao*.75+.25);col*=thread;col*=mix(.5,1.,smoothstep(0.,.10,tp.y));
 col+=K[12]*.10*max(n.y,0.)*(1.-dif)*ao;
 float rim=pow(1.-max(dot(n,v),0.),3.);col+=k2*rim*(.10+.42*sh)*.8;
 col*=.94+.12*hs(floor(g*3.));
 /* a write running along the weft */
 float row=smoothstep(.55,.1,abs(g.y+38.))+.7*smoothstep(.55,.1,abs(g.y+41.))+.5*smoothstep(.55,.1,abs(g.y+35.));
 float head=mix(-16.,18.,U);col+=vec3(1.,.93,.78)*row*smoothstep(head+.2,head-.2,P.x)*smoothstep(head-7.,head,P.x)*step(.001,U)*1.1;
 col=mix(col,K[12],smoothstep(11.,38.,dist)*.92);
 col=pow(col*1.13,vec3(.96));O=vec4(col+(hs(gl_FragCoord.xy+T)-.5)*.03,1);}`;
