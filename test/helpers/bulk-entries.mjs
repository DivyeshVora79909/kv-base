import { prepareCatalog } from '../../src/catalog.mjs';

export const tenant='bulk', index=['Entry',['group'],['at','tie']];
const field=field=>({field}), text={type:'string'};
const properties={group:text,at:text,tie:text,units:text};
export const catalog=prepareCatalog({name:'bulk',version:'1',models:{Entry:{
  schema:{type:'object',properties,required:Object.keys(properties),additionalProperties:false},
  indexes:[{version:'1',partitionFields:index[1],orderFields:index[2],
    roles:{group:'string',at:'integer',tie:'integer'},inputs:{amount:'integer'},
    aggregates:{running:{monoid:'prefix',input:'amount'}}}],
  memberships:['one','two'].map(slot=>({slot,index,partition:[field('group')],order:[field('at'),field('tie')],
    inputs:{amount:field('units')},onMissing:'reject'})),
}}});
export const entry=(i,group='a',at=i,units=i%13-7)=>({
  tenant,model:'Entry',id:String(i),owner:'test',createdAt:'0',data:{group,at:String(at),tie:String(i%3),units:String(units)},
});
