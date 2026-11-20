import json
from backend.app.pipeline.stages.findings_merge.runner import merge_similar_findings
from backend.app.pipeline.stages.prepare.codex_targeted_findings import combine_findings_with_targeted
from backend.app.services.findings.dedup.class_dedup import derive_class_key
from backend.app.services.findings.dedup.fuzzy_dedup import fuzzy_dedup
from backend.app.services.findings.findings_service import group_similar_findings


def pair():
    base={'severity':'РЕКОМЕНДАТЕЛЬНОЕ','category':'documentation','problem':'Проверить состав комплекта'}
    return [{**base,'id':'F-001','report_section':'technical_findings'},
            {**base,'id':'F-002','report_section':'questions'}]


def test_same_words_in_different_sections_survive_all_dedup_routes(tmp_path):
    findings=pair()
    assert len(group_similar_findings(findings)) == 2
    assert derive_class_key(findings[0]) != derive_class_key(findings[1])
    kept,_=fuzzy_dedup(findings)
    assert len(kept)==2
    path=tmp_path/'03_findings.json';path.write_text(json.dumps({'findings':findings}))
    merge_similar_findings('test',output_dir=tmp_path)
    assert len(json.loads(path.read_text())['findings'])==2
    result=combine_findings_with_targeted({'findings':[findings[0]]},[('targeted',{'findings':[findings[1]]})])
    assert len(result['findings'])==2


def test_same_section_duplicates_still_merge():
    findings=pair();findings[1]['report_section']='technical_findings'
    assert group_similar_findings(findings)[0]['_group']['merged_ids'] == ['F-001', 'F-002']
    kept,_=fuzzy_dedup(findings)
    assert len(kept)==1
    result=combine_findings_with_targeted({'findings':[findings[0]]},[('targeted',{'findings':[findings[1]]})])
    assert len(result['findings'])==1


def test_model_sheet_lists_and_mixed_page_labels_survive_merge(tmp_path):
    findings = pair()
    findings[0].update(sheet=[2.1, 3], page=[10, 2])
    findings[1].update(sheet="3", page="прил. А", report_section="technical_findings")
    path = tmp_path / "03_findings.json"
    path.write_text(json.dumps({"findings": findings}))

    grouped = group_similar_findings(findings)[0]
    merge_similar_findings("test", output_dir=tmp_path)
    persisted, = json.loads(path.read_text())["findings"]
    for merged in (grouped, persisted):
        assert merged["sheet"] == "2.1, 3"
        assert merged["page"] == [2, 10, "прил. А"]
    assert persisted["sub_findings"][0]["sheet"] == [2.1, 3]
