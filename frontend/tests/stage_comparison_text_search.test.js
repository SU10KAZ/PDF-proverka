import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';

const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
const css = readFileSync(new URL('../static/css/styles.css', import.meta.url), 'utf8');

describe('stage comparison PDF text search', () => {



  it('centers the active occurrence in paged and continuous modes', () => {
    expect(app).toContain('const SC_SEARCH_FOCUS_ZOOM = 2.5;');
    expect(app).toContain('function scCenterTextSearchResult(side, result)');
    expect(app).toContain('view.cx = x;');
    expect(app).toContain('view.cy = y;');
    expect(app).toContain('scSetContinuousAnchor(side, result.page, anchor)');
    expect(app).toContain('x, y, viewportX: 0.5, viewportY: 0.5');
  });
});
