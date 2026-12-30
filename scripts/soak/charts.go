package main

import (
	"encoding/json"
	"fmt"
	"html"
	"math"
	"sort"
	"strings"
)

// line is one series of a chart. Lines with the same key are one thing
// (a node across its restarts) and get one colour. bg: drawn grey, as
// context.
type line struct {
	name, key string
	pts       []pt
	bg        bool
}

type charts struct {
	title string
	body  strings.Builder
	n     int
}

const (
	cw, chh            = 920.0, 300.0
	padL, padR, padT   = 56.0, 120.0, 24.0
	padB               = 34.0
	maxColoured        = 8
	plotW, plotH       = cw - padL - padR, chh - padT - padB
	maxPointsPerSeries = 400
)

func niceStep(span float64, n int) float64 {
	if span <= 0 {
		return 1
	}
	raw := span / float64(n)
	mag := math.Pow(10, math.Floor(math.Log10(raw)))
	for _, m := range []float64{1, 2, 5, 10} {
		if raw <= m*mag {
			return m * mag
		}
	}
	return 10 * mag
}

func fmtTick(v float64) string {
	if v == math.Trunc(v) {
		return fmt.Sprintf("%.0f", v)
	}
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", v), "0"), ".")
}

func thin(p []pt) []pt {
	if len(p) <= maxPointsPerSeries {
		return p
	}
	step := float64(len(p)) / maxPointsPerSeries
	var out []pt
	for i := 0.0; int(i) < len(p); i += step {
		out = append(out, p[int(i)])
	}
	return append(out, p[len(p)-1])
}

func (c *charts) frame(title, unit, note string, xmax, ymax float64, xlabels []string) (sx func(float64) float64, sy func(float64) float64) {
	c.n++
	fmt.Fprintf(&c.body, "<section><h2>%s</h2>", html.EscapeString(title))
	if note != "" {
		fmt.Fprintf(&c.body, "<p class=note>%s</p>", html.EscapeString(note))
	}
	fmt.Fprintf(&c.body, `<div class=wrap><svg id="c%d" viewBox="0 0 %.0f %.0f" role="img" aria-label="%s">`, c.n, cw, chh, html.EscapeString(title))
	sx = func(x float64) float64 { return padL + x/xmax*plotW }
	sy = func(y float64) float64 { return padT + plotH - y/ymax*plotH }
	ys := niceStep(ymax, 5)
	for v := 0.0; v <= ymax+1e-9; v += ys {
		fmt.Fprintf(&c.body, `<line class=grid x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/><text class=tick x="%.1f" y="%.1f" text-anchor="end">%s</text>`,
			padL, padL+plotW, sy(v), sy(v), padL-6, sy(v)+4, fmtTick(v))
	}
	fmt.Fprintf(&c.body, `<text class=tick x="%.1f" y="%.1f">%s</text>`, 4.0, 11.0, html.EscapeString(unit))
	if xlabels == nil {
		xs := niceStep(xmax, 8)
		for v := 0.0; v <= xmax+1e-9; v += xs {
			fmt.Fprintf(&c.body, `<text class=tick x="%.1f" y="%.1f" text-anchor="middle">%s</text>`, sx(v), padT+plotH+16, fmtTick(v))
		}
		fmt.Fprintf(&c.body, `<text class=tick x="%.1f" y="%.1f" text-anchor="middle">minutes since the activity began</text>`, padL+plotW/2, chh-2)
	}
	fmt.Fprintf(&c.body, `<line class=axis x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, padL, padL+plotW, sy(0), sy(0))
	return
}

// add draws a line chart.
func (c *charts) add(title, unit, note string, lines []line) {
	var xmax, ymax float64
	hasData := false
	for _, l := range lines {
		for _, p := range l.pts {
			xmax, ymax = math.Max(xmax, p.x), math.Max(ymax, p.y)
			hasData = true
		}
	}
	if !hasData {
		fmt.Fprintf(&c.body, "<section><h2>%s</h2><p class=note>No data.</p></section>", html.EscapeString(title))
		return
	}
	if xmax <= 0 {
		xmax = 1
	}
	if ymax <= 0 {
		ymax = 1
	}
	ymax = math.Ceil(ymax*1.05/niceStep(ymax, 5)) * niceStep(ymax, 5)
	// Colours follow the thing, in a fixed order; what does not fit is grey.
	slot := map[string]int{}
	var keys []string
	for _, l := range lines {
		if !l.bg {
			if _, ok := slot[l.key]; !ok {
				slot[l.key] = 0
				keys = append(keys, l.key)
			}
		}
	}
	sort.Strings(keys)
	for i, k := range keys {
		if i < maxColoured {
			slot[k] = i + 1
		} else {
			delete(slot, k)
		}
	}
	sx, sy := c.frame(title, unit, note, xmax, ymax, nil)
	type hov struct {
		N string       `json:"n"`
		P [][2]float64 `json:"p"`
	}
	var hv []hov
	draw := func(l line, class string, width float64) {
		p := thin(l.pts)
		var sb strings.Builder
		for i, q := range p {
			if i > 0 {
				sb.WriteByte(' ')
			}
			fmt.Fprintf(&sb, "%.1f,%.1f", sx(q.x), sy(q.y))
		}
		if len(p) == 1 {
			fmt.Fprintf(&c.body, `<circle class="%s dot" cx="%.1f" cy="%.1f" r="3"/>`, class, sx(p[0].x), sy(p[0].y))
		} else {
			fmt.Fprintf(&c.body, `<polyline class="%s" fill="none" stroke-width="%.1f" stroke-linejoin="round" points="%s"/>`, class, width, sb.String())
		}
		h := hov{N: l.name}
		for _, q := range p {
			h.P = append(h.P, [2]float64{math.Round(q.x*100) / 100, math.Round(q.y*100) / 100})
		}
		hv = append(hv, h)
	}
	for _, l := range lines {
		if _, ok := slot[l.key]; !ok {
			draw(l, "bgl", 1)
		}
	}
	lastY := map[string]pt{}
	for _, l := range lines {
		if s, ok := slot[l.key]; ok {
			draw(l, fmt.Sprintf("s%d", s), 2)
			if len(l.pts) > 0 && l.pts[len(l.pts)-1].x >= lastY[l.key].x {
				lastY[l.key] = l.pts[len(l.pts)-1]
			}
		}
	}
	// Names at the line ends, kept apart.
	type lab struct {
		key string
		y   float64
	}
	var labs []lab
	for _, k := range keys {
		if _, ok := slot[k]; ok {
			labs = append(labs, lab{k, sy(lastY[k].y)})
		}
	}
	sort.Slice(labs, func(i, j int) bool { return labs[i].y < labs[j].y })
	for i := 1; i < len(labs); i++ {
		if labs[i].y-labs[i-1].y < 13 {
			labs[i].y = labs[i-1].y + 13
		}
	}
	for _, l := range labs {
		fmt.Fprintf(&c.body, `<rect class="s%d sw" x="%.1f" y="%.1f" width="10" height="3"/><text class=lab x="%.1f" y="%.1f">%s</text>`,
			slot[l.key], padL+plotW+6, l.y-1.5, padL+plotW+20, l.y+4, html.EscapeString(l.key))
	}
	fmt.Fprintf(&c.body, `<line class=cross x1="0" x2="0" y1="%.1f" y2="%.1f" visibility="hidden"/><circle class=mark r="4" visibility="hidden"/></svg><div class=tip hidden></div></div>`, padT, padT+plotH)
	grey := 0
	for _, l := range lines {
		if _, ok := slot[l.key]; !ok {
			grey++
		}
	}
	if grey > 0 {
		fmt.Fprintf(&c.body, `<p class=legend><span class="sw bgsw"></span> grey: the other %d line(s); move the pointer over a line to read its name and value</p>`, grey)
	}
	b, _ := json.Marshal(map[string]any{"xmax": xmax, "ymax": ymax, "unit": unit, "s": hv})
	fmt.Fprintf(&c.body, `<script type="application/json" id="d%d">%s</script></section>`, c.n, b)
}

// addBars draws a bar chart of one series.
func (c *charts) addBars(title, unit string, labels []string, vals []float64) {
	var ymax float64
	for _, v := range vals {
		ymax = math.Max(ymax, v)
	}
	if ymax == 0 {
		fmt.Fprintf(&c.body, "<section><h2>%s</h2><p class=note>No data.</p></section>", html.EscapeString(title))
		return
	}
	ymax = math.Ceil(ymax*1.1/niceStep(ymax, 5)) * niceStep(ymax, 5)
	_, sy := c.frame(title, unit, "", 1, ymax, labels)
	bw := plotW / float64(len(vals))
	for i, v := range vals {
		x := padL + float64(i)*bw + bw*0.2
		w := bw * 0.6
		y := sy(v)
		if v > 0 {
			hgt := sy(0) - y
			r := math.Min(4, hgt)
			fmt.Fprintf(&c.body, `<path class="s1 bar" d="M%.1f,%.1f v%.1f q0,-%.1f %.1f,-%.1f h%.1f q%.1f,0 %.1f,%.1f v%.1f z"><title>%s: %.0f</title></path>`,
				x, sy(0), -(hgt - r), r, r, r, w-2*r, r, r, r, hgt-r, html.EscapeString(labels[i]), v)
			fmt.Fprintf(&c.body, `<text class=lab x="%.1f" y="%.1f" text-anchor="middle">%.0f</text>`, x+w/2, y-4, v)
		}
		fmt.Fprintf(&c.body, `<text class=tick x="%.1f" y="%.1f" text-anchor="middle">%s</text>`, x+w/2, padT+plotH+16, html.EscapeString(labels[i]))
	}
	c.body.WriteString(`</svg></div></section>`)
}

func (c *charts) html() string {
	return `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>` + html.EscapeString(c.title) + `</title>
<style>
:root{--surface:#ffffff;--page:#f9f9f9;--ink:#191919;--ink2:#666666;--grid:#e6e6e6;--bg:#c4c4c4;
--c1:#257de0;--c2:#f47230;--c3:#00b894;--c4:#f2a600;--c5:#ee7fac;--c6:#008a17;--c7:#6a4ce2;--c8:#ec4647}
@media (prefers-color-scheme:dark){:root{--surface:#191919;--page:#0b0b0b;--ink:#efefef;--ink2:#9c9c9c;--grid:#2e2e2e;--bg:#4a4a4a;
--c1:#338ced;--c2:#e76624;--c3:#00a888;--c4:#d28e05;--c5:#e24d8b;--c6:#0aac23;--c7:#9887ef;--c8:#eb6263}}
body{margin:0;background:var(--page);color:var(--ink);font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:960px;margin:0 auto;padding:24px 16px 64px}
h1{font-size:20px;margin:0 0 4px}h2{font-size:15px;margin:0 0 2px}
section{background:var(--surface);border-radius:8px;padding:14px 16px 10px;margin:14px 0}
.note,.legend,.sub{color:var(--ink2);font-size:12px;margin:0 0 4px}
.wrap{position:relative}svg{width:100%;height:auto;display:block}
.grid{stroke:var(--grid);stroke-width:1}.axis{stroke:var(--ink2);stroke-width:1}
.tick{fill:var(--ink2);font-size:11px}.lab{fill:var(--ink);font-size:11px}
.bgl{stroke:var(--bg)}.bgsw{display:inline-block;width:14px;height:2px;background:var(--bg);vertical-align:middle}
polyline.s1,circle.s1{stroke:var(--c1)}polyline.s2,circle.s2{stroke:var(--c2)}polyline.s3,circle.s3{stroke:var(--c3)}polyline.s4,circle.s4{stroke:var(--c4)}
polyline.s5,circle.s5{stroke:var(--c5)}polyline.s6,circle.s6{stroke:var(--c6)}polyline.s7,circle.s7{stroke:var(--c7)}polyline.s8,circle.s8{stroke:var(--c8)}
rect.s1,path.s1{fill:var(--c1)}rect.s2{fill:var(--c2)}rect.s3{fill:var(--c3)}rect.s4{fill:var(--c4)}rect.s5{fill:var(--c5)}rect.s6{fill:var(--c6)}rect.s7{fill:var(--c7)}rect.s8{fill:var(--c8)}
.dot{fill:none;stroke-width:2}.cross{stroke:var(--ink2);stroke-width:1;stroke-dasharray:3 3}.mark{fill:var(--surface);stroke:var(--ink);stroke-width:2}
.tip{position:absolute;pointer-events:none;background:var(--ink);color:var(--surface);font-size:12px;padding:4px 8px;border-radius:4px;white-space:nowrap;transform:translate(-50%,-130%)}
</style></head><body><main>
<h1>` + html.EscapeString(c.title) + `</h1>
<p class=sub>The numbers behind every chart are in REPORT.md and the csv folder beside this file. Move the pointer over a line chart to read the nearest value.</p>
` + c.body.String() + `
</main><script>
document.querySelectorAll('svg[id^=c]').forEach(function(svg){
  var d=document.getElementById('d'+svg.id.slice(1)); if(!d) return;
  var data=JSON.parse(d.textContent), tip=svg.parentNode.querySelector('.tip'), cross=svg.querySelector('.cross'), mark=svg.querySelector('.mark');
  var W=` + fmt.Sprint(cw) + `,H=` + fmt.Sprint(chh) + `,L=` + fmt.Sprint(padL) + `,T=` + fmt.Sprint(padT) + `,PW=` + fmt.Sprint(plotW) + `,PH=` + fmt.Sprint(plotH) + `;
  function hide(){tip.hidden=true;cross.setAttribute('visibility','hidden');mark.setAttribute('visibility','hidden');}
  svg.addEventListener('mouseleave',hide);
  svg.addEventListener('mousemove',function(e){
    var r=svg.getBoundingClientRect(), mx=(e.clientX-r.left)/r.width*W, my=(e.clientY-r.top)/r.height*H, best=null, bd=1e18;
    data.s.forEach(function(s){s.p.forEach(function(p){
      var x=L+p[0]/data.xmax*PW, y=T+PH-p[1]/data.ymax*PH, dd=(x-mx)*(x-mx)+(y-my)*(y-my);
      if(dd<bd){bd=dd;best={n:s.n,x:x,y:y,v:p};}
    });});
    if(!best||bd>3600){hide();return;}
    cross.setAttribute('x1',best.x);cross.setAttribute('x2',best.x);cross.setAttribute('visibility','visible');
    mark.setAttribute('cx',best.x);mark.setAttribute('cy',best.y);mark.setAttribute('visibility','visible');
    tip.textContent=best.n+': '+best.v[1]+' '+data.unit+' at minute '+best.v[0];
    tip.style.left=(best.x/W*r.width)+'px';tip.style.top=(best.y/H*r.height)+'px';tip.hidden=false;
  });
});
</script></body></html>
`
}
