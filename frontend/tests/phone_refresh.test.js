import {describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
const source = app.slice(app.indexOf('const pullHint ='), app.indexOf('onUnmounted(cancelPhoneRefresh)'));

function gesture({scrollTop=0, dx=0, dy=100, blocked=false, cancel=false, mobile=true, dirty=false} = {}) {
    const reload = vi.fn();
    const ref = value => ({value});
    const ctx = {ref, phoneScreen:{matches:mobile}, window:{innerWidth:390, location:{reload}},
        document:{querySelector:()=>blocked}, scPairingDirty:ref(dirty)};
    for (const key of ['phoneMenu','scUploadsActive','uploadLoading','scPairingSaving','schedPlanEdit']) ctx[key] = ref(false);
    vm.runInNewContext(source, ctx);
    const area = {scrollTop, closest:()=>null, addEventListener:vi.fn(), removeEventListener:vi.fn()};
    ctx.beginPhoneRefresh({target:area, currentTarget:area, touches:[{clientX:120, clientY:120}]});
    area.addEventListener.mock.calls[0]?.[1]({touches:[{clientX:120+dx, clientY:120+dy}], cancelable:true, preventDefault(){}});
    if (cancel) ctx.cancelPhoneRefresh();
    ctx.finishPhoneRefresh({touches:[]});
    ctx.finishPhoneRefresh({touches:[]});
    return reload.mock.calls.length;
}

describe('Phone pull to refresh', () => {
    it('refreshes only once on release at the top', () => expect(gesture()).toBe(1));
    it.each([{dx:120}, {dy:35}, {dy:-120}, {scrollTop:150}, {cancel:true}, {mobile:false}, {blocked:true}, {dirty:true}])(
        'ignores %j', options => expect(gesture(options)).toBe(0));
});
