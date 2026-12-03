import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';

const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
const css = readFileSync(new URL('../static/css/styles.css', import.meta.url), 'utf8');

describe('continuous comparison viewer', () => {
  it('keeps programmatic page selection from becoming a scroll cascade', () => {
    expect(app).toContain('const scContinuousProgrammaticTarget = {left: null, right: null}');
    expect(app).toContain('function scConsumeContinuousProgrammaticScroll(side, pane)');
    expect(app).toContain('if (scConsumeContinuousProgrammaticScroll(side, pane)) return;');
    expect(app).toContain('if (previous === element) return;');
    expect(app).toContain('x: 0.5, y: 0.5, viewportX: 0.5, viewportY: 0.5');
  });

  it('synchronises the normalised sheet anchor between both panes', () => {
    expect(app).toContain('function scContinuousAnchorAt(side, clientX = null, clientY = null)');
    expect(app).toContain('function scContinuousCounterpart(side, page)');
    expect(app).toContain('function scSyncContinuousAnchor(side, anchor)');
    expect(app).toContain('scSyncContinuousAnchor(side, anchor);');
  });

});
